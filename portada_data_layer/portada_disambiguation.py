import logging
import os
import shutil
from dataclasses import dataclass, fields
from typing import Any, Callable, Dict, List, Literal, Optional, Sequence, Union

from pyspark.sql import Column, DataFrame, functions as F
from pyspark.sql.types import ArrayType, StructType
from pyspark.sql.window import Window
from splink import Linker, block_on
from splink.backends.spark import SparkAPI
from splink.blocking_analysis import count_comparisons_from_blocking_rule

from portada_data_layer.portada_patcher_data_layer import BoatFactPatcherDataLayer
from portada_data_layer.portada_linker_with_splink import (
    DEFAULT_TOP_N_PER_TEXT,
    PortadaLinkerWithSplink,
)
from portada_data_layer import DeltaDataLayer, TracedDataFrame
from portada_data_layer.portada_delta_common import registry_to_portada_builder, BoatFactConstants
from portada_data_layer.portada_extraction_for_disambiguation import BoatFactCitationExtractor, BoatFactVoicesExtractor

logger = logging.getLogger(__name__)

SparkCheckpointCleanup = Optional[Literal["start", "stop"]]
CANDIDATES_COLUMN = "candidates"
_CITATION_ENRICHMENT_FIELDS = (CANDIDATES_COLUMN,)
# Single-candidate columns written before candidate lists; dropped on re-enrichment.
_LEGACY_CITATION_ENRICHMENT_FIELDS = ("voice_id", "voice_normalized", "match_probability")

LIST_TYPE_COMPLETE = "complete"
LIST_TYPE_INCOMPLETE = "incomplete"


@dataclass(frozen=True)
class CandidateSelection:
    """Which predicted names become a citation's candidates.

    * ``threshold``: absolute minimum ``match_probability`` of a candidate.
    * ``list_type``: ``"complete"`` when the known voices cover every possible
      entity: a non-blank citation with no name above the threshold still gets
      its top-scoring name(s). ``"incomplete"`` keeps only names above the
      threshold (unknown entities are left for a later discovery phase).
    * ``max_tied_candidates``: in that complete-list fallback, names tied at the
      top score are added all together, or none when there are more than this.
    * ``max_weight_gap``: optional pruning, in bits of ``match_weight``. A name
      above the threshold is kept only if its weight is at least the top
      name's weight minus this gap (10 bits = 1024 times less likely than the
      top). Probabilities saturate near 1 (``barca`` 100 % vs ``bergantin``
      99.2 %) while weights do not (27.1 vs 6.9). ``None`` disables it.

    Read from ``entity_categories.<entity>.candidate_selection`` of the
    disambiguation config; missing keys take these defaults.
    """

    list_type: str = LIST_TYPE_COMPLETE
    threshold: float = 0.65
    max_tied_candidates: int = 15
    max_weight_gap: Optional[float] = None

    def __post_init__(self):
        if self.list_type not in (LIST_TYPE_COMPLETE, LIST_TYPE_INCOMPLETE):
            raise ValueError(
                f"list_type must be '{LIST_TYPE_COMPLETE}' or '{LIST_TYPE_INCOMPLETE}', "
                f"got {self.list_type!r}"
            )
        if not 0.0 <= float(self.threshold) <= 1.0:
            raise ValueError(f"threshold must be between 0 and 1, got {self.threshold!r}")
        if int(self.max_tied_candidates) < 1:
            raise ValueError(
                f"max_tied_candidates must be at least 1, got {self.max_tied_candidates!r}"
            )
        if self.max_weight_gap is not None and float(self.max_weight_gap) < 0:
            raise ValueError(f"max_weight_gap must be >= 0, got {self.max_weight_gap!r}")

    @classmethod
    def from_entity_cfg(cls, entity_cfg: Optional[Dict[str, Any]]) -> "CandidateSelection":
        values = dict((entity_cfg or {}).get("candidate_selection") or {})
        valid_keys = {f.name for f in fields(cls)}
        unknown_keys = set(values) - valid_keys
        if unknown_keys:
            raise ValueError(
                f"Unknown candidate_selection keys: {', '.join(sorted(unknown_keys))}. "
                f"Valid keys: {', '.join(sorted(valid_keys))}"
            )
        return cls(**values)

    @property
    def stored_candidates_per_text(self) -> int:
        """Names to keep per text in batch storage: enough to see a tie larger
        than ``max_tied_candidates``."""
        return max(DEFAULT_TOP_N_PER_TEXT, int(self.max_tied_candidates) + 1)


def select_candidates(
    df_predictions: Union[DataFrame, TracedDataFrame],
    selection: Optional[CandidateSelection] = None,
    text_col: str = "citation",
) -> DataFrame:
    """Candidate list per citation text from text-level (or expanded) predictions.

    Returns ``(text_col, candidates)`` where ``candidates`` is an array of
    ``struct<voice_id, voice_normalized, voice, match_probability, rank>``
    ordered by decreasing probability. Texts that end up with no candidate are
    absent. Null and blank texts never get candidates.
    """
    selection = selection or CandidateSelection()
    if isinstance(df_predictions, TracedDataFrame):
        df_predictions = df_predictions.toSparkDataFrame()
    required = [text_col, "normalized_name", "name", "match_probability"]
    if selection.max_weight_gap is not None:
        required.append("match_weight")
    for col_name in required:
        if col_name not in df_predictions.columns:
            raise ValueError(f"df_predictions must include column '{col_name}'")

    prob = F.col("match_probability")
    weight = (
        F.col("match_weight").cast("double")
        if "match_weight" in df_predictions.columns
        else F.lit(None).cast("double")
    )
    voice = (
        F.col("voice").cast("string")
        if "voice" in df_predictions.columns
        else F.lit(None).cast("string")
    )
    scored = df_predictions.select(
        F.col(text_col),
        "normalized_name",
        "name",
        voice.alias("voice"),
        prob.cast("double").alias("match_probability"),
        weight.alias("match_weight"),
    ).filter(
        F.col(text_col).isNotNull()
        & (F.trim(F.col(text_col)) != F.lit(""))
        & F.col("normalized_name").isNotNull()
        & prob.isNotNull()
    )
    # One row per name (expanded input repeats a text once per citation).
    per_name = Window.partitionBy(text_col, "normalized_name").orderBy(
        prob.desc(), F.col("voice")
    )
    scored = scored.withColumn("_dup", F.row_number().over(per_name)).filter(
        F.col("_dup") == 1
    ).drop("_dup")

    by_text = Window.partitionBy(text_col)
    scored = (
        scored.withColumn("_top", F.max(prob).over(by_text))
        .withColumn(
            "_n_top", F.sum(F.when(prob == F.col("_top"), 1).otherwise(0)).over(by_text)
        )
        .withColumn("_top_weight", F.max(F.col("match_weight")).over(by_text))
    )
    threshold = F.lit(float(selection.threshold))
    keep = prob >= threshold
    if selection.max_weight_gap is not None:
        keep = keep & (
            F.col("match_weight")
            >= F.col("_top_weight") - F.lit(float(selection.max_weight_gap))
        )
    if selection.list_type == LIST_TYPE_COMPLETE:
        keep = keep | (
            (F.col("_top") < threshold)
            & (prob == F.col("_top"))
            & (F.col("_n_top") <= F.lit(int(selection.max_tied_candidates)))
        )

    rank_window = Window.partitionBy(text_col).orderBy(prob.desc(), F.col("normalized_name"))
    ranked = scored.filter(keep).withColumn("rank", F.row_number().over(rank_window))
    collected = ranked.groupBy(text_col).agg(
        F.sort_array(
            F.collect_list(
                F.struct(
                    F.col("rank").cast("int").alias("rank"),
                    F.col("name").cast("string").alias("voice_id"),
                    F.col("normalized_name").cast("string").alias("voice_normalized"),
                    F.col("voice").alias("voice"),
                    F.col("match_probability").alias("match_probability"),
                )
            )
        ).alias("_sorted")
    )
    return collected.select(
        F.col(text_col),
        F.transform(
            F.col("_sorted"),
            lambda c: F.struct(
                c["voice_id"].alias("voice_id"),
                c["voice_normalized"].alias("voice_normalized"),
                c["voice"].alias("voice"),
                c["match_probability"].alias("match_probability"),
                c["rank"].alias("rank"),
            ),
        ).alias(CANDIDATES_COLUMN),
    )


@dataclass(frozen=True)
class EntityDisambiguationSpec:
    """How to train, predict, enrich and persist one voice-citation entity.

    ``cfg_key`` is the key in ``disambiguation_cfg["entity_categories"]``;
    ``extract_citations(layer, df_entries)`` returns the citations to link;
    ``save_enriched`` is the name of the ``BoatFactDisambiguation`` method that
    stores the enriched citations.
    """

    cfg_key: str
    entity_field_name: str
    known_entity: str
    model_file: str
    batches_subdir: str
    results_subdir: str
    extract_citations: Callable
    save_enriched: str


# Default spec values per entity (cfg_key defaults to the entity name).
_DEFAULT_ENTITY_SPEC_VALUES: Dict[str, Dict[str, Any]] = {
    "port": dict(
        entity_field_name="travel_departure_port",
        known_entity=BoatFactConstants.PORT_ENTITY,
        model_file="port_model.json",
        batches_subdir="port_training_results",
        results_subdir="port_training_results",
        extract_citations=lambda layer, df: layer.extract_ports(df),
        save_enriched="save_enriched_port_citations",
    ),
    "ship_type": dict(
        entity_field_name="ship_type",
        known_entity=BoatFactConstants.SHIP_TYPE_ENTITY,
        model_file="ship_type_model.json",
        batches_subdir="ship_type_training_results",
        results_subdir="ship_type_training_results",
        extract_citations=lambda layer, df: layer.extract_ship_types(df),
        save_enriched="save_enriched_ship_type_citations",
    ),
    "ship_tons": dict(
        entity_field_name="ship_tons_unit",
        known_entity=BoatFactConstants.SHIP_TONS_ENTITY,
        model_file="ship_tons_model.json",
        batches_subdir="ship_tons_training_results",
        results_subdir="ship_tons_training_results",
        extract_citations=lambda layer, df: layer.extract_ship_tons_units(df),
        save_enriched="save_enriched_ship_tons_unit_citations",
    ),
    "travel_duration": dict(
        entity_field_name="travel_duration_unit",
        known_entity=BoatFactConstants.TRAVEL_DURATION_ENTITY,
        model_file="travel_duration_model.json",
        batches_subdir="travel_duration_training_results",
        results_subdir="travel_duration_training_results",
        extract_citations=lambda layer, df: layer.extract_travel_duration(df),
        save_enriched="save_enriched_travel_duration_citations",
    ),
    "master_role": dict(
        entity_field_name="master_role",
        known_entity=BoatFactConstants.MASTER_ROLE_ENTITY,
        model_file="master_role_model.json",
        batches_subdir="master_role_training_results",
        results_subdir="master_role_training_results",
        extract_citations=lambda layer, df: layer.extract_master_roles(df),
        save_enriched="save_enriched_master_role_citations",
    ),
    "commodity": dict(
        entity_field_name="cargo_commodity",
        known_entity=BoatFactConstants.COMMODITY_ENTITY,
        model_file="commodity_model.json",
        batches_subdir="commodity_training_results",
        results_subdir="commodity_training_results",
        extract_citations=lambda layer, df: layer.extract_cargo_comodities(df),
        save_enriched="save_enriched_cargo_commodity_citations",
    ),
    "unit": dict(
        entity_field_name="cargo_unit",
        known_entity=BoatFactConstants.UNIT_ENTITY,
        model_file="unit_model.json",
        batches_subdir="unit_training_results",
        results_subdir="unit_training_results",
        extract_citations=lambda layer, df: layer.extract_cargo_units(df),
        save_enriched="save_enriched_cargo_unit_citations",
    ),
    "flag": dict(
        entity_field_name="ship_flag",
        known_entity=BoatFactConstants.FLAG_ENTITY,
        model_file="flag_model.json",
        batches_subdir="flag_training_results",
        results_subdir="flag_training_results",
        extract_citations=lambda layer, df: layer.extract_ship_flags(df),
        save_enriched="save_enriched_ship_flag_citations",
    ),
}


def default_entity_spec(
    entity_name: str, params: Optional[Dict[str, Any]] = None
) -> EntityDisambiguationSpec:
    """Build the spec for ``entity_name``: values in ``params`` override the defaults.

    Every key of ``params`` is optional and must be an ``EntityDisambiguationSpec``
    field; missing keys take the default value for that entity.
    """
    if entity_name not in _DEFAULT_ENTITY_SPEC_VALUES:
        raise ValueError(
            f"Unknown entity '{entity_name}'. "
            f"Known entities: {', '.join(_DEFAULT_ENTITY_SPEC_VALUES)}"
        )
    params = dict(params or {})
    valid_keys = {f.name for f in fields(EntityDisambiguationSpec)}
    unknown_keys = set(params) - valid_keys
    if unknown_keys:
        raise ValueError(
            f"Unknown EntityDisambiguationSpec keys: {', '.join(sorted(unknown_keys))}. "
            f"Valid keys: {', '.join(sorted(valid_keys))}"
        )
    values = {"cfg_key": entity_name, **_DEFAULT_ENTITY_SPEC_VALUES[entity_name], **params}
    return EntityDisambiguationSpec(**values)


def default_entity_specs() -> List[EntityDisambiguationSpec]:
    """Default specs of every entity (excludes ship/master/merchant names)."""
    return [default_entity_spec(name) for name in _DEFAULT_ENTITY_SPEC_VALUES]


@registry_to_portada_builder
class BoatFactDisambiguation(DeltaDataLayer, BoatFactCitationExtractor, BoatFactVoicesExtractor):
    _ENRICHED_CITATIONS_CONTAINER = "enriched_citations"

    def __init__(self, builder=None, cfg_json: dict = None):
        super().__init__(builder=builder, cfg_json=cfg_json)
        self.disambiguation_cfg = {}
        self.algorithms = {}
        self._current_process_level = 2
        self._cleaned_entries_container_path = "ship_entries"
        self._sample_for_training_container_path = "reviewed_entries"
        self.started = False
        self.redis_params = None
        self.__container_path = "ship_entries"
        self._spark_checkpoint_dir: Optional[str] = None
        self.spark_checkpoint_cleanup: SparkCheckpointCleanup = None

    def set_spark_checkpoint_dir(self, path: str):
        """Set the Spark/Splink checkpoint directory used for intermediate materialization."""
        self._spark_checkpoint_dir = path
        return self

    def set_spark_checkpoint_cleanup(self, when: SparkCheckpointCleanup):
        """When to delete checkpoint files: 'start', 'stop', or None to keep them."""
        if when not in (None, "start", "stop"):
            raise ValueError("spark_checkpoint_cleanup must be None, 'start', or 'stop'")
        self.spark_checkpoint_cleanup = when
        return self

    def get_spark_checkpoint_dir(self) -> str:
        """Return the resolved Spark checkpoint directory path."""
        return self._resolve_spark_checkpoint_dir()

    def _resolve_spark_checkpoint_dir(self) -> str:
        if self._spark_checkpoint_dir:
            return os.path.abspath(self._spark_checkpoint_dir)
        return os.path.abspath(os.path.join(os.getcwd(), "data", "spark_checkpoints"))

    def _cleanup_spark_checkpoint_dir(self) -> None:
        checkpoint_dir = self._resolve_spark_checkpoint_dir()
        if os.path.isdir(checkpoint_dir):
            shutil.rmtree(checkpoint_dir)
            logger.info("Removed Spark checkpoint directory: %s", checkpoint_dir)

    def _configure_spark_checkpoint_dir(self) -> None:
        if not self.is_initialized():
            raise RuntimeError("Spark session must be initialized before configuring checkpoint dir")
        checkpoint_dir = self._resolve_spark_checkpoint_dir()
        os.makedirs(checkpoint_dir, exist_ok=True)
        self.spark.sparkContext.setCheckpointDir(checkpoint_dir)
        logger.info("Spark checkpoint directory set to: %s", checkpoint_dir)

    def read_ship_entries(self) -> TracedDataFrame:
        ship_entries_df = self.read_delta(self.__container_path)
        return ship_entries_df

    def save_ship_entries(self, ship_entries_df: TracedDataFrame) -> TracedDataFrame:
        self.save_entries(self.__container_path, entries_df=ship_entries_df, key_id_name="entry_id",
                         partition_by=["publication_name"])
        return ship_entries_df

    def save_entries(self, *container_path, entries_df: TracedDataFrame, key_id_name: str, partition_by:list = None) -> TracedDataFrame:
        entries_df = entries_df.sortWithinPartitions(*partition_by)
        if len(container_path) > 0:
            container_path = (self.__container_path,)
        self.write_delta(*container_path, df=entries_df, mode="merge", key_id_name=key_id_name, partition_by=partition_by)
        return entries_df

    def get_path_for_delta_lake(self, *container_path):
        return self._resolve_path(*container_path)

    def set_redis_params(self, host, port, db=3):
        self.redis_params = {"host": host, "port": port, "db": db}

    def start_session(self):
        if self.spark_checkpoint_cleanup == "start":
            self._cleanup_spark_checkpoint_dir()
        os.makedirs(self._resolve_spark_checkpoint_dir(), exist_ok=True)
        super().start_session()
        self._configure_spark_checkpoint_dir()
        patcher = BoatFactPatcherDataLayer(cfg_json=self.get_configuration())
        if self.redis_params is not None:
            patcher.set_delta_data_version_manager_params(host=self.redis_params["host"], port=self.redis_params["port"], db=self.redis_params["db"])
            patcher.patch_if_needed()
        elif self.sequencer_params is not None:
            patcher.set_delta_data_version_manager_params(host=self.sequencer_params["host"], port=self.sequencer_params["port"])
            patcher.patch_if_needed()
        elif not self._use_redis_metadata:
            patcher.patch_if_needed()
        else:
            raise ValueError("No redis params or sequencer params set")

    def stop_session(self):
        super().stop_session()
        if self.spark_checkpoint_cleanup == "stop":
            self._cleanup_spark_checkpoint_dir()

    def use_disambiguation_cfg(self, disambiguation_cfg: dict):
        self.disambiguation_cfg = disambiguation_cfg
        return self

    def read_cleaned_entries(self, *container_path):
        df = self.read_delta(*container_path, process_level_dir=self._process_level_dirs_[self._current_process_level-1])
        return df

    def read_cleaned_ship_entries(self) -> TracedDataFrame:
        ship_entries_df = self.read_cleaned_entries(self._cleaned_entries_container_path)
        return ship_entries_df

    def read_sample_for_training(self):
        df = self.read_delta(self._sample_for_training_container_path, self._cleaned_entries_container_path, process_level_dir=self._process_level_dirs_[self._current_process_level-1])
        return df

    def get_cleaned_known_entity_voices(self, known_entity: str = None, df_entities: Union[DataFrame,TracedDataFrame] = None) -> Union[DataFrame,TracedDataFrame]:
        """
        Given a known entity, return a DataFrame with the voices associated with each name.
        If no known entity is provided, use the df_entities provided.

        Parameters
        ----------
        known_entity : str
            The known entity to extract voices from.
        df_entities : DataFrame, optional
            The DataFrame containing the known entities to extract voices from.

        Returns
        -------
        DataFrame
            A DataFrame with the voices associated with each name.
        """
        if known_entity is not None:
            df_entities = self.read_delta("known_entities", known_entity, process_level_dir=self._process_level_dirs_[self._current_process_level-1])
        if df_entities is None:
            raise ValueError("No known entities found")
        df_voices = BoatFactVoicesExtractor.get_known_entity_voices(df_entities=df_entities)
        return df_voices

    def enrich_citations_with_predictions(
        self,
        df_predictions: Union[DataFrame, TracedDataFrame],
        df_citations: Union[DataFrame, TracedDataFrame],
        candidate_selection: Optional[CandidateSelection] = None,
        text_col: str = "citation",
    ) -> DataFrame:
        """Add the ``candidates`` list of each citation from the predictions.

        ``df_predictions`` is the text-level output of
        ``PortadaLinkerWithSplink.ensure_text_predictions`` (or the per-citation
        ``ensure_expanded_predictions``); both carry ``text_col``. Candidates are
        chosen per text with ``candidate_selection`` (see
        :func:`select_candidates`) and joined onto every citation with that
        text. Citations without candidates get an empty list.
        """
        if df_predictions is None:
            raise ValueError("df_predictions is required")
        if df_citations is None:
            raise ValueError("df_citations is required")
        if isinstance(df_citations, TracedDataFrame):
            df_citations = df_citations.toSparkDataFrame()
        if text_col not in df_citations.columns:
            raise ValueError(f"df_citations must include column '{text_col}'")

        candidates = select_candidates(df_predictions, candidate_selection, text_col)
        candidates_type = candidates.schema[CANDIDATES_COLUMN].dataType

        stale = [
            c
            for c in (*_LEGACY_CITATION_ENRICHMENT_FIELDS, CANDIDATES_COLUMN)
            if c in df_citations.columns
        ]
        if stale:
            df_citations = df_citations.drop(*stale)

        return df_citations.join(candidates, on=text_col, how="left").withColumn(
            CANDIDATES_COLUMN,
            F.coalesce(F.col(CANDIDATES_COLUMN), F.array().cast(candidates_type)),
        )

    @staticmethod
    def _combine_citation_frames(
        df_citations: Union[
            DataFrame,
            TracedDataFrame,
            Sequence[Union[DataFrame, TracedDataFrame, None]],
        ],
    ) -> Union[DataFrame, TracedDataFrame]:
        if isinstance(df_citations, (list, tuple)):
            combined = None
            for frame in df_citations:
                if frame is None:
                    continue
                spark_df = (
                    frame.toSparkDataFrame()
                    if isinstance(frame, TracedDataFrame)
                    else frame
                )
                if combined is None:
                    combined = spark_df
                else:
                    combined = combined.unionByName(spark_df, allowMissingColumns=True)
            if combined is None:
                raise ValueError("df_citations sequence is empty")
            return combined
        return df_citations

    def enrich_entries_with_citations(
        self,
        df_citations: Union[
            DataFrame,
            TracedDataFrame,
            Sequence[Union[DataFrame, TracedDataFrame, None]],
        ],
        df_entries: Union[DataFrame, TracedDataFrame],
    ) -> Union[DataFrame, TracedDataFrame]:
        """Write citation disambiguation results back onto entries.

        ``df_citations`` may be a single DataFrame or a sequence of citation
        DataFrames (e.g. ports, flags, commodities). They are unioned before
        enrichment so all fields are applied to ``df_entries``.

        Uses ``field_origin`` to locate the target field on each entry:

        * Simple scalar field (e.g. ``ship_flag``): adds
          ``{field}_candidates``.
        * Array / nested path (e.g. ``travel_port_of_call_list`` or
          ``cargo_list.cargo_merchant_name``): uses citation ``*_idx``
          columns (in schema order) to update the element at that
          position, attaching ``candidates`` on the containing struct
          (``{leaf}_candidates`` when the path is nested).

        Single-candidate columns of earlier runs (``{field}_voice_id``…) are
        dropped from the entries.
        """
        if df_citations is None:
            raise ValueError("df_citations is required")
        if df_entries is None:
            raise ValueError("df_entries is required")
        df_citations = self._combine_citation_frames(df_citations)
        for col_name in ("entry_id", "field_origin", *_CITATION_ENRICHMENT_FIELDS):
            if col_name not in df_citations.columns:
                raise ValueError(f"df_citations must include column '{col_name}'")
        if "entry_id" not in df_entries.columns:
            raise ValueError("df_entries must include column 'entry_id'")

        field_origins = [
            row["field_origin"]
            for row in df_citations.select("field_origin").distinct().collect()
            if row["field_origin"] is not None
        ]
        result = df_entries
        for field_origin in field_origins:
            cites = df_citations.filter(F.col("field_origin") == field_origin)
            result = self._enrich_entries_for_field_origin(result, cites, field_origin)
        return result

    def _enrich_entries_for_field_origin(
        self,
        df_entries: Union[DataFrame, TracedDataFrame],
        df_citations: Union[DataFrame, TracedDataFrame],
        field_origin: str,
    ) -> Union[DataFrame, TracedDataFrame]:
        path = [p for p in field_origin.split(".") if p]
        if not path:
            raise ValueError(f"Invalid field_origin: {field_origin!r}")

        root = path[0]
        if root not in df_entries.columns:
            raise ValueError(
                f"field_origin '{field_origin}' refers to missing entry column '{root}'"
            )

        root_type = df_entries.schema[root].dataType
        idx_cols = [c for c in df_citations.columns if c.endswith("_idx")]

        if isinstance(root_type, ArrayType):
            if not idx_cols:
                raise ValueError(
                    f"field_origin '{field_origin}' is an array field but "
                    "df_citations has no '*_idx' index column"
                )
            return self._enrich_array_field(df_entries, df_citations, path, idx_cols)

        if len(path) > 1:
            raise ValueError(
                f"field_origin '{field_origin}' is nested but '{root}' is not an array"
            )
        return self._enrich_simple_field(df_entries, df_citations, field_origin)

    @staticmethod
    def _enrichment_sidecar_names(field_name: str) -> Dict[str, str]:
        return {
            src: f"{field_name}_{src}"
            for src in _CITATION_ENRICHMENT_FIELDS
        }

    def _enrich_simple_field(
        self,
        df_entries: Union[DataFrame, TracedDataFrame],
        df_citations: Union[DataFrame, TracedDataFrame],
        field_name: str,
    ) -> Union[DataFrame, TracedDataFrame]:
        rename = self._enrichment_sidecar_names(field_name)
        best = df_citations.select(
            "entry_id",
            *[F.col(src).alias(dst) for src, dst in rename.items()],
        )
        # One enriched citation expected per entry for a scalar field.
        rank_window = Window.partitionBy("entry_id").orderBy(F.col("entry_id"))
        best = (
            best.withColumn("_rank", F.row_number().over(rank_window))
            .filter(F.col("_rank") == 1)
            .drop("_rank")
        )

        legacy = [f"{field_name}_{src}" for src in _LEGACY_CITATION_ENRICHMENT_FIELDS]
        existing = [c for c in (*rename.values(), *legacy) if c in df_entries.columns]
        if existing:
            df_entries = df_entries.drop(*existing)
        return df_entries.join(best, on="entry_id", how="left")

    def _enrich_array_field(
        self,
        df_entries: Union[DataFrame, TracedDataFrame],
        df_citations: Union[DataFrame, TracedDataFrame],
        path: Sequence[str],
        idx_cols: Sequence[str],
    ) -> Union[DataFrame, TracedDataFrame]:
        array_depth = self._array_depth_along_path(df_entries.schema[path[0]].dataType, path)
        if len(idx_cols) < array_depth:
            raise ValueError(
                f"field_origin '{'.'.join(path)}' needs {array_depth} index column(s), "
                f"found: {list(idx_cols)}"
            )
        idx_cols = list(idx_cols[:array_depth])

        if array_depth == 1:
            return self._enrich_single_level_array(df_entries, df_citations, path, idx_cols[0])
        if array_depth == 2:
            return self._enrich_two_level_array(
                df_entries, df_citations, path, idx_cols[0], idx_cols[1]
            )
        raise ValueError(
            f"Unsupported nested array depth {array_depth} for field_origin '{'.'.join(path)}'"
        )

    @staticmethod
    def _array_depth_along_path(root_type, path: Sequence[str]) -> int:
        """Count how many array levels are crossed to reach the leaf named by path."""
        depth = 0
        dtype = root_type
        # path[0] is the root column already resolved to root_type
        for i, segment in enumerate(path):
            if i == 0:
                if isinstance(dtype, ArrayType):
                    depth += 1
                    dtype = dtype.elementType
                continue
            if not isinstance(dtype, StructType):
                break
            field = next((f for f in dtype.fields if f.name == segment), None)
            if field is None:
                break
            dtype = field.dataType
            if isinstance(dtype, ArrayType):
                depth += 1
                dtype = dtype.elementType
        return depth

    @staticmethod
    def _attach_enrichment_to_struct(elem: Column, leaf_name: Optional[str]) -> Column:
        """Attach voice_* fields onto a struct element Column."""
        if leaf_name:
            rename = {
                src: f"{leaf_name}_{src}" for src in _CITATION_ENRICHMENT_FIELDS
            }
        else:
            rename = {src: src for src in _CITATION_ENRICHMENT_FIELDS}

        out = elem
        for src, dst in rename.items():
            out = out.withField(dst, F.col(f"_enrich.{src}"))
        return out

    def _enrich_single_level_array(
        self,
        df_entries: Union[DataFrame, TracedDataFrame],
        df_citations: Union[DataFrame, TracedDataFrame],
        path: Sequence[str],
        idx_col: str,
    ) -> Union[DataFrame, TracedDataFrame]:
        array_col = path[0]
        # path == [array] -> enrich the element itself;
        # path == [array, leaf] -> enrich with leaf-prefixed sidecar fields on the element.
        leaf_name = path[1] if len(path) > 1 else None

        exploded = df_entries.select(
            "entry_id",
            F.posexplode_outer(F.col(array_col)).alias("_arr_idx", "_elem"),
        )
        cites = df_citations.select(
            "entry_id",
            F.col(idx_col).cast("int").alias("_arr_idx"),
            F.struct(*[F.col(c) for c in _CITATION_ENRICHMENT_FIELDS]).alias("_enrich"),
        )
        joined = exploded.join(cites, on=["entry_id", "_arr_idx"], how="left")
        # Every element gets the field (null when uncited) so all elements keep
        # one struct type; withField on a null element stays null.
        joined = joined.withColumn(
            "_elem", self._attach_enrichment_to_struct(F.col("_elem"), leaf_name)
        )

        rebuilt_arrays = (
            joined.groupBy("entry_id")
            .agg(
                F.sort_array(
                    F.collect_list(
                        F.when(
                            F.col("_arr_idx").isNotNull(),
                            F.struct(F.col("_arr_idx").alias("i"), F.col("_elem").alias("e")),
                        )
                    )
                ).alias("_sorted")
            )
            .withColumn(
                array_col,
                # Untyped null: the rebuilt elements carry the new fields, so the
                # original array type would not match.
                F.when(F.size(F.col("_sorted")) == 0, F.lit(None)).otherwise(
                    F.expr("transform(_sorted, x -> x.e)")
                ),
            )
            .select("entry_id", array_col)
        )
        return df_entries.drop(array_col).join(rebuilt_arrays, on="entry_id", how="left")

    def _enrich_two_level_array(
        self,
        df_entries: Union[DataFrame, TracedDataFrame],
        df_citations: Union[DataFrame, TracedDataFrame],
        path: Sequence[str],
        outer_idx_col: str,
        inner_idx_col: str,
    ) -> Union[DataFrame, TracedDataFrame]:
        """Enrich paths like cargo_list.cargo[.cargo_commodity] (array → struct → array)."""
        if len(path) < 2:
            raise ValueError(
                f"Two-level array enrichment expects path like "
                f"'array.inner_array[.leaf]', got '{'.'.join(path)}'"
            )
        array_col, inner_array_name = path[0], path[1]
        leaf_name = path[2] if len(path) > 2 else None

        outer = df_entries.select(
            "entry_id",
            F.posexplode_outer(F.col(array_col)).alias("_outer_idx", "_outer_elem"),
        )
        inner = outer.select(
            "entry_id",
            "_outer_idx",
            "_outer_elem",
            F.posexplode_outer(F.col(f"_outer_elem.{inner_array_name}")).alias(
                "_inner_idx", "_inner_elem"
            ),
        )
        cites = df_citations.select(
            "entry_id",
            F.col(outer_idx_col).cast("int").alias("_outer_idx"),
            F.col(inner_idx_col).cast("int").alias("_inner_idx"),
            F.struct(*[F.col(c) for c in _CITATION_ENRICHMENT_FIELDS]).alias("_enrich"),
        )
        joined = inner.join(cites, on=["entry_id", "_outer_idx", "_inner_idx"], how="left")
        # Same struct type for cited and uncited elements (field null when uncited).
        joined = joined.withColumn(
            "_inner_elem", self._attach_enrichment_to_struct(F.col("_inner_elem"), leaf_name)
        )

        outer_rebuilt = (
            joined.groupBy("entry_id", "_outer_idx", "_outer_elem")
            .agg(
                F.sort_array(
                    F.collect_list(
                        F.when(
                            F.col("_inner_idx").isNotNull(),
                            F.struct(
                                F.col("_inner_idx").alias("i"),
                                F.col("_inner_elem").alias("e"),
                            ),
                        )
                    )
                ).alias("_inner_sorted")
            )
            .withColumn(
                "_outer_elem",
                # withField on a null outer element stays null. An empty inner
                # list stays empty and a null one null, typed as the rebuilt list.
                F.col("_outer_elem").withField(
                    inner_array_name,
                    F.when(
                        F.col(f"_outer_elem.{inner_array_name}").isNull(), F.lit(None)
                    ).otherwise(F.expr("transform(_inner_sorted, x -> x.e)")),
                ),
            )
            .drop("_inner_sorted")
        )

        rebuilt_arrays = (
            outer_rebuilt.groupBy("entry_id")
            .agg(
                F.sort_array(
                    F.collect_list(
                        F.when(
                            F.col("_outer_idx").isNotNull(),
                            F.struct(
                                F.col("_outer_idx").alias("i"),
                                F.col("_outer_elem").alias("e"),
                            ),
                        )
                    )
                ).alias("_outer_sorted")
            )
            .withColumn(
                array_col,
                F.when(F.size(F.col("_outer_sorted")) == 0, F.lit(None)).otherwise(
                    F.expr("transform(_outer_sorted, x -> x.e)")
                ),
            )
            .select("entry_id", array_col)
        )
        return df_entries.drop(array_col).join(rebuilt_arrays, on="entry_id", how="left")

    def save_enriched_citations(
            self,
            df: Union[DataFrame, TracedDataFrame],
            entity_name: str,
            mode: str = "overwrite",
            key_id_name: str = "id",
    ) -> Union[DataFrame, TracedDataFrame]:
        """Write enriched citations to ``enriched_citations/<entity_name>`` (silver)."""
        self.write_delta(
            self._ENRICHED_CITATIONS_CONTAINER,
            entity_name,
            df=df,
            mode=mode,
            key_id_name=key_id_name,
        )
        return df

    def read_enriched_citations(self, entity_name: str) -> TracedDataFrame:
        return self.read_delta(self._ENRICHED_CITATIONS_CONTAINER, entity_name)

    def save_enriched_port_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "port")

    def save_enriched_ship_type_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "ship_type")

    def save_enriched_ship_tons_unit_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "ship_tons")

    def save_enriched_ship_flag_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "flag")

    def save_enriched_master_role_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "master_role")

    def save_enriched_cargo_commodity_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "commodity")

    def save_enriched_cargo_unit_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "unit")

    def save_enriched_travel_duration_citations(self, df: Union[DataFrame, TracedDataFrame]):
        return self.save_enriched_citations(df, "travel_duration")
