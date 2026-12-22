from __future__ import annotations

import json
import math
import os
import re
from collections import defaultdict
from typing import Any, Dict, Iterator, List, Literal, Optional, Tuple, Union

from typing_extensions import Self

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window
from splink import SettingsCreator

from portada_data_layer.similarity_algorithms import (
    AbstractEmbeddingModelAlgorithm,
    LinkerPreprocessCache,
    PhoneticDmAlgorithm,
    RootLevenshteinAlgorithm,
    SimilarityAlgorithm,
    SoundexAlgorithm,
    TokenCoverageAlgorithm,
    instantiate_similarity_algorithms,
)
from portada_data_layer.traced_data_frame import TracedDataFrame

from splink import Linker
from splink.backends.spark import SparkAPI

BatchOutputStorage = Literal["auto", "parquet_dirs", "delta"]
BATCH_INDEX_COLUMN = "batch_index"
# Best names kept per unique citation text in the batch storage. Rank >= 6 is
# already negligible; 20 leaves room to detect ties at the top probability.
DEFAULT_TOP_N_PER_TEXT = 20
# Sibling Delta table (or ``scored_names_NNNN`` parquet dirs) recording which
# voice names each batch was scored against, so new voices can be detected.
SCORED_NAMES_SUFFIX = "_scored_names"
# Prefix of the per-comparison partial match weight columns (see
# PortadaLinkerWithSplink.with_comparison_partial_weights).
PARTIAL_WEIGHT_PREFIX = "w_"
# Entity config key with per-entity thresholds/params for shared algorithms
# (see PortadaLinkerWithSplink._algorithm_overrides).
ALGORITHM_OVERRIDES_KEY = "algorithm_overrides"
_ALGORITHM_OVERRIDE_FIELDS = ("thresholds", "params")
_SCORED_NAMES_DIR_PREFIX = "scored_names_"
# Optional keys of ``entity_cfg["match_prior"]`` (see ``resolve_match_prior``).
_MATCH_PRIOR_KEYS = ("probability_two_random_records_match", "unknown_rate")


def _as_spark_df(df):
    """Unwrap a TracedDataFrame into a plain Spark DataFrame.

    The linker chains many joins/unions per batch; TracedDataFrame lineage
    metadata (``large_name``) grows ~3x per join and exhausts driver memory.
    Lineage is not needed inside disambiguation, so it is dropped here.
    """
    if isinstance(df, TracedDataFrame):
        return df.toSparkDataFrame()
    return df


class PortadaLinkerWithSplink:
    def __init__(
        self,
        citations: Optional[DataFrame] = None,
        voices: Optional[DataFrame] = None,
        reviewed_data: Optional[DataFrame] = None,
        entity_cfg: Optional[dict[str, Any]] = None,
        disambiguation_cfg: Optional[dict[str, Any]] = None,
        entity_name: Optional[str] = None,
        entity_field_name: Optional[str] = None,
        spark_session: Optional[SparkSession] = None,
    ) -> None:
        self.citations = _as_spark_df(citations)
        self.voices = _as_spark_df(voices)
        self.reviewed_data = _as_spark_df(reviewed_data)
        self.entity_cfg = entity_cfg
        self.disambiguation_cfg = disambiguation_cfg
        self.entity_name = entity_name
        self.entity_field_name = entity_field_name
        self.spark_session = spark_session
        self.algorithms: Optional[List[SimilarityAlgorithm]] = None
        self.citations_unique_values: Optional[DataFrame] = None
        self.voices_unique_values: Optional[DataFrame] = None
        self.linker: Optional[Linker] = None
        self.model_path: Optional[str] = None
        self.predictions = None
        self.text_predictions: Optional[DataFrame] = None
        self.expanded_predictions: Optional[DataFrame] = None
        self._spark_checkpoint_dir: Optional[str] = None
        self._preprocess_cache: Optional[LinkerPreprocessCache] = None
        self._voices_linker_prepared: Optional[DataFrame] = None
        self._splink_udfs_registered = False

    def with_citations(self, citations: DataFrame) -> Self:
        self.citations = _as_spark_df(citations)
        return self

    def with_voices(self, voices: DataFrame) -> Self:
        self.voices = _as_spark_df(voices)
        return self

    def with_reviewed_data(self, reviewed_data: DataFrame) -> Self:
        self.reviewed_data = _as_spark_df(reviewed_data)
        return self

    def with_entity_cfg(self, entity_cfg: dict[str, Any]) -> Self:
        self.entity_cfg = entity_cfg
        return self

    def with_disambiguation_cfg(self, disambiguation_cfg: dict[str, Any]) -> Self:
        self.disambiguation_cfg = disambiguation_cfg
        return self

    def with_entity_name(self, entity_name: str) -> Self:
        self.entity_name = entity_name
        return self

    def with_entity_field_name(self, entity_field_name: str) -> Self:
        self.entity_field_name = entity_field_name
        return self

    def with_spark_session(self, spark_session: SparkSession) -> Self:
        self.spark_session = spark_session
        return self

    def with_spark_checkpoint_dir(self, path: str) -> Self:
        self._spark_checkpoint_dir = os.path.abspath(path)
        return self

    def get_spark_checkpoint_dir(self) -> Optional[str]:
        return self._spark_checkpoint_dir

    def calculate_algorithms(self, output_name: str) -> None:
        if self.entity_cfg is None:
            raise ValueError("entity_cfg is required to build algorithms")
        algorithm_cfg = (self.disambiguation_cfg or {}).get("general_config_algorithms", {})
        algorithm_keys = self.entity_cfg.get("algorithms", [])
        overrides = self._algorithm_overrides(algorithm_keys)
        algorithms = []
        for algorithm_key in algorithm_keys:
            alg_entry = algorithm_cfg[algorithm_key]
            override = overrides.get(algorithm_key, {})
            class_name = alg_entry["class"]
            thresholds = override.get("thresholds", alg_entry["thresholds"])
            params = {**alg_entry.get("params", {}), **override.get("params", {})}
            alg = instantiate_similarity_algorithms(
                class_name,
                self.entity_cfg["field_l"],
                self.entity_cfg["field_r"],
                output_name=output_name,
                thresholds=thresholds,
                params=params,
            )
            algorithms.append(alg)
        self.algorithms = algorithms

    def _algorithm_overrides(self, algorithm_keys: List[str]) -> Dict[str, dict]:
        """Per-entity changes to shared algorithms: ``entity_cfg["algorithm_overrides"]``.

        Maps an algorithm key of this entity to ``thresholds`` (replace the
        shared ones) and/or ``params`` (merged over the shared ones, key by
        key), so tuning an algorithm for one field leaves the other fields'
        models untouched. The class cannot be overridden: use another entry in
        ``general_config_algorithms`` for that.
        """
        overrides = self.entity_cfg.get(ALGORITHM_OVERRIDES_KEY) or {}
        if not isinstance(overrides, dict):
            raise ValueError(f"{ALGORITHM_OVERRIDES_KEY} must be an object keyed by algorithm")
        for algorithm_key, override in overrides.items():
            if algorithm_key not in algorithm_keys:
                raise ValueError(
                    f"{ALGORITHM_OVERRIDES_KEY}: '{algorithm_key}' is not one of this entity's "
                    f"algorithms {list(algorithm_keys)}"
                )
            if not isinstance(override, dict):
                raise ValueError(f"{ALGORITHM_OVERRIDES_KEY}['{algorithm_key}'] must be an object")
            unknown = set(override) - set(_ALGORITHM_OVERRIDE_FIELDS)
            if unknown:
                raise ValueError(
                    f"{ALGORITHM_OVERRIDES_KEY}['{algorithm_key}']: unknown keys {sorted(unknown)}; "
                    f"allowed {list(_ALGORITHM_OVERRIDE_FIELDS)}"
                )
            thresholds = override.get("thresholds")
            if thresholds is not None and (
                not isinstance(thresholds, list)
                or not thresholds
                or not all(isinstance(t, (int, float)) for t in thresholds)
            ):
                raise ValueError(
                    f"{ALGORITHM_OVERRIDES_KEY}['{algorithm_key}'].thresholds must be a non-empty list of numbers"
                )
            if "params" in override and not isinstance(override["params"], dict):
                raise ValueError(f"{ALGORITHM_OVERRIDES_KEY}['{algorithm_key}'].params must be an object")
        return overrides

    def _ensure_spark_session(self) -> SparkSession:
        if self.spark_session is None:
            raise ValueError("A SparkSession is required")
        session = self.spark_session
        if session.sparkContext.getCheckpointDir() is None:
            if self._spark_checkpoint_dir:
                spark_checkpoint_dir = self._spark_checkpoint_dir
            else:
                spark_checkpoint_dir = os.path.abspath(
                    os.path.join(os.getcwd(), "data", "spark_checkpoints")
                )
            os.makedirs(spark_checkpoint_dir, exist_ok=True)
            session.sparkContext.setCheckpointDir(spark_checkpoint_dir)
        return session

    def _ensure_preprocess_cache(self) -> LinkerPreprocessCache:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required for preprocess cache")
        if self._preprocess_cache is None:
            self._preprocess_cache = LinkerPreprocessCache(self.entity_field_name)
        return self._preprocess_cache

    def _linker_seed_frames(self) -> Tuple[DataFrame, DataFrame]:
        if self.citations is None or self.voices is None:
            raise ValueError("citations and voices are required")
        citation_seed = SimilarityAlgorithm.force_unique(self.citations, self._field_l())
        voice_seed = SimilarityAlgorithm.force_unique(self.voices, self._field_r())
        return citation_seed, voice_seed

    def _warm_preprocess_cache(
        self,
        citations_df: DataFrame,
        voices_df: DataFrame,
    ) -> DataFrame:
        self._ensure_algorithms_ready()
        cache = self._ensure_preprocess_cache()
        citation_seed, voice_seed = self._linker_seed_frames()
        cache.register_udfs(self.algorithms, citation_seed, voice_seed)

        cache.ensure_side_cached(
            voices_df,
            self._field_r(),
            self._field_r(),
            "voice",
            self.algorithms,
            citation_seed,
        )
        cache.ensure_side_cached(
            citations_df,
            self._field_l(),
            self._field_l(),
            "citation",
            self.algorithms,
            voice_seed,
        )
        linker_cols = self.linker_columns_for_algorithms()
        voices_linker = cache.lookup_linker_rows(
            voices_df,
            self._field_r(),
            self._field_r(),
            "voice",
            linker_cols,
        )
        self._voices_linker_prepared = voices_linker
        return voices_linker

    def _linker_voice_count(self, voices_df: DataFrame) -> int:
        return SimilarityAlgorithm.force_unique(voices_df, self._field_r()).count()

    def _input_table_aliases(self) -> list[str]:
        if self.entity_cfg is None:
            raise ValueError("entity_cfg is required")
        return [
            self.entity_cfg.get("field_l", "citation"),
            self.entity_cfg.get("field_r", "voice"),
        ]

    def _field_l(self) -> str:
        if self.entity_cfg is None:
            raise ValueError("entity_cfg is required")
        return self.entity_cfg.get("field_l", "citation")

    def _field_r(self) -> str:
        if self.entity_cfg is None:
            raise ValueError("entity_cfg is required")
        return self.entity_cfg.get("field_r", "voice")

    def _ensure_algorithms_ready(self) -> None:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to prepare linker input data")
        if not self.algorithms:
            self.calculate_algorithms(self.entity_field_name)

    def _prepare_citations_and_voices_for_linking(
        self, citations_df: Optional[DataFrame] = None
    ) -> Tuple[DataFrame, DataFrame]:
        if self.citations is None and citations_df is None:
            raise ValueError("citations is required")
        if self.voices is None:
            raise ValueError("voices is required")
        source_citations = citations_df if citations_df is not None else self.citations
        voices_linker = self._warm_preprocess_cache(source_citations, self.voices)
        cache = self._ensure_preprocess_cache()
        linker_cols = self.linker_columns_for_algorithms()
        citations_linker = cache.lookup_linker_rows(
            source_citations,
            self._field_l(),
            self._field_l(),
            "citation",
            linker_cols,
        )
        return citations_linker, voices_linker

    def _prepare_voices_for_linking(self, voices: Optional[DataFrame] = None) -> DataFrame:
        voices_df = voices if voices is not None else self.voices
        if voices_df is None:
            raise ValueError("voices is required")
        if self.citations is None:
            raise ValueError("citations is required to seed voice preprocessing")
        if voices is None and self._voices_linker_prepared is not None:
            return self._voices_linker_prepared

        self._ensure_algorithms_ready()
        cache = self._ensure_preprocess_cache()
        citation_seed, voice_seed = self._linker_seed_frames()
        cache.register_udfs(self.algorithms, citation_seed, voice_seed)
        cache.ensure_side_cached(
            voices_df,
            self._field_r(),
            self._field_r(),
            "voice",
            self.algorithms,
            citation_seed,
        )
        linker_cols = self.linker_columns_for_algorithms()
        voices_linker = cache.lookup_linker_rows(
            voices_df,
            self._field_r(),
            self._field_r(),
            "voice",
            linker_cols,
        )
        if voices is None:
            self._voices_linker_prepared = voices_linker
        return voices_linker

    def _prepare_citations_for_linking(
        self,
        citations_df: DataFrame,
        voices_linker: DataFrame,
        voices: Optional[DataFrame] = None,
    ) -> DataFrame:
        voices_df = voices if voices is not None else self.voices
        if voices_df is None:
            raise ValueError("voices is required")
        self._ensure_algorithms_ready()
        cache = self._ensure_preprocess_cache()
        citation_seed, voice_seed = self._linker_seed_frames()
        if not cache.udfs_registered:
            cache.register_udfs(self.algorithms, citation_seed, voice_seed)
        voice_seed = SimilarityAlgorithm.force_unique(voices_df, self._field_r())
        cache.ensure_side_cached(
            citations_df,
            self._field_l(),
            self._field_l(),
            "citation",
            self.algorithms,
            voice_seed,
        )
        linker_cols = self.linker_columns_for_algorithms()
        return cache.lookup_linker_rows(
            citations_df,
            self._field_l(),
            self._field_l(),
            "citation",
            linker_cols,
        )

    @staticmethod
    def _batch_storage_kind(output_dir: str, output_storage: BatchOutputStorage) -> str:
        if output_storage not in ("auto", "parquet_dirs", "delta"):
            raise ValueError("output_storage must be 'auto', 'parquet_dirs', or 'delta'")
        if output_storage == "delta":
            return "delta"
        if output_storage == "parquet_dirs":
            return "parquet_dirs"
        if re.match(r"\w+://", output_dir):
            return "delta"
        return "parquet_dirs"

    def _delta_batch_table_exists(self, output_dir: str) -> bool:
        from delta.tables import DeltaTable

        session = self._ensure_spark_session()
        try:
            return DeltaTable.isDeltaTable(session, output_dir)
        except Exception:
            return False

    def _list_batch_paths(self, output_dir: str) -> List[str]:
        if not os.path.isdir(output_dir):
            return []
        paths: List[str] = []
        for name in sorted(os.listdir(output_dir)):
            batch_path = os.path.join(output_dir, name)
            if name.startswith("batch_") and os.path.isdir(batch_path):
                paths.append(batch_path)
        return paths

    @staticmethod
    def _scored_names_delta_path(output_dir: str) -> str:
        return output_dir.rstrip("/") + SCORED_NAMES_SUFFIX

    def _list_scored_names_paths(self, output_dir: str) -> List[str]:
        if not os.path.isdir(output_dir):
            return []
        return [
            os.path.join(output_dir, name)
            for name in sorted(os.listdir(output_dir))
            if name.startswith(_SCORED_NAMES_DIR_PREFIX)
            and os.path.isdir(os.path.join(output_dir, name))
        ]

    def _load_scoring_coverage(
        self,
        output_dir: str,
        output_storage: BatchOutputStorage = "auto",
    ) -> Tuple[Optional[DataFrame], Optional[DataFrame]]:
        """Return ``(scored_texts, scored_names)`` of stored batches, or ``(None, None)``.

        ``scored_texts``: distinct (text, batch_index) in the batch storage.
        ``scored_names``: distinct (batch_index, normalized_name) each batch was
        scored against (top-N storage alone cannot tell which names were tried).
        """
        storage_kind = self._batch_storage_kind(output_dir, output_storage)
        session = self._ensure_spark_session()
        field_l = self._field_l()
        if storage_kind == "delta":
            if not self._delta_batch_table_exists(output_dir):
                return None, None
            batches = session.read.format("delta").load(output_dir)
            names_path = self._scored_names_delta_path(output_dir)
            if self._delta_batch_table_exists(names_path):
                names = session.read.format("delta").load(names_path)
            else:
                names = None
        else:
            batch_paths = self._list_batch_paths(output_dir)
            if not batch_paths:
                return None, None
            batches = session.read.option("mergeSchema", "true").parquet(*batch_paths)
            names_paths = self._list_scored_names_paths(output_dir)
            names = session.read.parquet(*names_paths) if names_paths else None

        if BATCH_INDEX_COLUMN not in batches.columns or field_l not in batches.columns:
            raise ValueError(
                f"Batch storage at {output_dir} has no '{field_l}'/'{BATCH_INDEX_COLUMN}' "
                "columns: it was written in the old per-citation format. Delete it and "
                "predict again."
            )
        scored_texts = batches.select(field_l, BATCH_INDEX_COLUMN).distinct()
        if names is None:
            names = session.createDataFrame(
                [],
                StructType(
                    [
                        StructField(BATCH_INDEX_COLUMN, IntegerType()),
                        StructField("normalized_name", StringType()),
                    ]
                ),
            )
        scored_names = names.select(
            F.col(BATCH_INDEX_COLUMN).cast("int").alias(BATCH_INDEX_COLUMN), "normalized_name"
        ).distinct()
        return scored_texts, scored_names

    def _unique_citation_texts(self, citations: Optional[DataFrame] = None) -> DataFrame:
        """One representative citation row per distinct, non-blank text."""
        citations_df = citations if citations is not None else self.citations
        if citations_df is None:
            raise ValueError("citations is required")
        field_l = self._field_l()
        return citations_df.filter(
            F.col(field_l).isNotNull() & (F.trim(F.col(field_l)) != F.lit(""))
        ).dropDuplicates([field_l])

    def _pending_texts_and_voices(
        self,
        texts: DataFrame,
        scored_texts: Optional[DataFrame],
        scored_names: Optional[DataFrame],
    ) -> Tuple[DataFrame, DataFrame]:
        """Texts still to score and the voices to score them against.

        A text is pending when it was never scored, or when the union of names
        of the batches that scored it misses a current voice name. Voices are
        all of them if any text is new, otherwise only the missing names.
        """
        if self.voices is None:
            raise ValueError("voices is required")
        voices = self.voices
        if scored_texts is None:
            return texts, voices

        field_l = self._field_l()
        current_names = voices.select("normalized_name").distinct()
        new_texts = texts.join(scored_texts.select(field_l).distinct(), on=field_l, how="left_anti")

        # Group texts by the set of batches that scored them: there are few
        # distinct sets, so the names check runs per set, not per text × name.
        text_sig = scored_texts.groupBy(field_l).agg(
            F.concat_ws(
                ",", F.array_sort(F.collect_set(F.col(BATCH_INDEX_COLUMN).cast("string")))
            ).alias("_sig")
        )
        sigs = text_sig.select("_sig").distinct()
        sig_names = (
            sigs.withColumn(BATCH_INDEX_COLUMN, F.explode(F.split(F.col("_sig"), ",")))
            .withColumn(BATCH_INDEX_COLUMN, F.col(BATCH_INDEX_COLUMN).cast("int"))
            .join(scored_names, on=BATCH_INDEX_COLUMN, how="inner")
            .select("_sig", "normalized_name")
            .distinct()
        )
        missing = sigs.crossJoin(current_names).join(
            sig_names, on=["_sig", "normalized_name"], how="left_anti"
        )
        stale_texts = text_sig.join(missing.select("_sig").distinct(), on="_sig", how="inner").select(
            field_l
        )
        texts_pending = new_texts.unionByName(texts.join(stale_texts, on=field_l, how="inner"))
        if texts_pending.limit(1).count() == 0:
            return texts.limit(0), voices.limit(0)

        if new_texts.limit(1).count() > 0:
            return texts_pending, voices
        names_pending = missing.select("normalized_name").distinct()
        return texts_pending, voices.join(names_pending, on="normalized_name", how="inner")

    def _next_batch_index(
        self,
        output_dir: str,
        output_storage: BatchOutputStorage = "auto",
    ) -> int:
        storage_kind = self._batch_storage_kind(output_dir, output_storage)
        if storage_kind == "delta":
            if not self._delta_batch_table_exists(output_dir):
                return 0
            session = self._ensure_spark_session()
            batches = session.read.format("delta").load(output_dir)
            if BATCH_INDEX_COLUMN not in batches.columns:
                return 0
            max_index = batches.agg(F.max(BATCH_INDEX_COLUMN).alias("max_index")).collect()[0][
                "max_index"
            ]
            if max_index is None:
                return 0
            return int(max_index) + 1

        batch_paths = self._list_batch_paths(output_dir)
        if not batch_paths:
            return 0
        max_index = -1
        for path in batch_paths:
            name = os.path.basename(path)
            try:
                max_index = max(max_index, int(name.split("_", 1)[1]))
            except (IndexError, ValueError):
                continue
        return max_index + 1

    def _read_all_batches(
        self,
        output_dir: str,
        output_storage: BatchOutputStorage = "auto",
    ) -> DataFrame:
        storage_kind = self._batch_storage_kind(output_dir, output_storage)
        session = self._ensure_spark_session()
        if storage_kind == "delta":
            if not self._delta_batch_table_exists(output_dir):
                raise ValueError(f"No Delta batch table found at {output_dir}")
            batches = session.read.format("delta").load(output_dir)
            if BATCH_INDEX_COLUMN in batches.columns:
                batches = batches.drop(BATCH_INDEX_COLUMN)
            return batches

        batch_paths = self._list_batch_paths(output_dir)
        if not batch_paths:
            raise ValueError(f"No batch parquet directories found in {output_dir}")
        session = self._ensure_spark_session()
        batches = session.read.option("mergeSchema", "true").parquet(*batch_paths)
        if BATCH_INDEX_COLUMN in batches.columns:
            batches = batches.drop(BATCH_INDEX_COLUMN)
        return batches

    def _dedupe_text_predictions(self, text_predictions: DataFrame) -> DataFrame:
        """Keep one row per (text, normalized_name): a text rescored for new voices
        appears in several batches."""
        field_l = self._field_l()
        window = Window.partitionBy(field_l, "normalized_name").orderBy(
            F.col("match_probability").desc_nulls_last()
        )
        return (
            text_predictions.withColumn("_dup", F.row_number().over(window))
            .filter(F.col("_dup") == 1)
            .drop("_dup")
        )

    def ensure_text_predictions(
        self,
        output_dir: Optional[str] = None,
        output_storage: BatchOutputStorage = "auto",
        reload: bool = False,
    ) -> DataFrame:
        """Return text-level predictions (best names per unique citation text).

        Uses the cached ``text_predictions`` unless ``reload``; otherwise reads
        every stored batch from ``output_dir``.
        """
        if self.text_predictions is not None and not reload:
            return self.text_predictions
        if output_dir is None:
            raise ValueError(
                "text_predictions is not loaded; provide output_dir to read stored batches"
            )
        self.text_predictions = self._dedupe_text_predictions(
            self._read_all_batches(output_dir, output_storage)
        )
        return self.text_predictions

    def ensure_expanded_predictions(
        self,
        output_dir: Optional[str] = None,
        output_storage: BatchOutputStorage = "auto",
        reload: bool = False,
    ) -> DataFrame:
        """Return per-citation predictions (citations × their kept names).

        If ``expanded_predictions`` is already cached and ``reload`` is False, returns
        the cached DataFrame. Otherwise expands the text-level predictions read
        from ``output_dir`` onto ``self.citations``.
        """
        if self.expanded_predictions is not None and not reload:
            return self.expanded_predictions
        text_predictions = self.ensure_text_predictions(output_dir, output_storage, reload=reload)
        self.expanded_predictions = self.expand_text_predictions(text_predictions)
        return self.expanded_predictions

    def _write_batch(
        self,
        batch_result: DataFrame,
        output_dir: str,
        storage_kind: str,
        batch_index: int,
        scored_names: Optional[DataFrame] = None,
    ) -> str:
        """Append one batch; then record the names it was scored against.

        Names go last: if the run dies in between, the batch's texts look
        unscored for those names and are scored again (duplicates are deduped
        on read), never the other way round.
        """
        if storage_kind == "delta":
            (
                batch_result.withColumn(BATCH_INDEX_COLUMN, F.lit(batch_index))
                .write.format("delta")
                .mode("append")
                .save(output_dir)
            )
            if scored_names is not None:
                (
                    scored_names.select("normalized_name")
                    .distinct()
                    .withColumn(BATCH_INDEX_COLUMN, F.lit(batch_index))
                    .write.format("delta")
                    .mode("append")
                    .save(self._scored_names_delta_path(output_dir))
                )
            return output_dir

        os.makedirs(output_dir, exist_ok=True)
        batch_path = os.path.join(output_dir, f"batch_{batch_index:04d}")
        batch_result.withColumn(BATCH_INDEX_COLUMN, F.lit(batch_index)).write.mode(
            "overwrite"
        ).parquet(batch_path)
        if scored_names is not None:
            (
                scored_names.select("normalized_name")
                .distinct()
                .withColumn(BATCH_INDEX_COLUMN, F.lit(batch_index))
                .write.mode("overwrite")
                .parquet(
                    os.path.join(output_dir, f"{_SCORED_NAMES_DIR_PREFIX}{batch_index:04d}")
                )
            )
        return batch_path

    @staticmethod
    def _citation_batch_size_from_max_pairs(max_pairs_per_batch: int, voice_count: int) -> int:
        if max_pairs_per_batch <= 0:
            raise ValueError("max_pairs_per_batch must be positive")
        if voice_count <= 0:
            raise ValueError("voice_count must be positive")
        return max(1, max_pairs_per_batch // voice_count)

    def _iter_citation_batches(
        self,
        batch_size: int,
        citations: Optional[DataFrame] = None,
        key_col: Optional[str] = None,
    ) -> Iterator[DataFrame]:
        citations_df = citations if citations is not None else self.citations
        if citations_df is None:
            raise ValueError("citations is required")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")

        if key_col is not None:
            id_col = key_col
        else:
            id_col = "id" if "id" in citations_df.columns else citations_df.columns[0]
        n_rows = citations_df.count()
        if n_rows == 0:
            return

        n_batches = max(1, (n_rows + batch_size - 1) // batch_size)
        indexed = citations_df.withColumn(
            "_batch_id",
            F.pmod(F.xxhash64(F.col(id_col)), F.lit(n_batches)).cast("int"),
        )
        batch_ids = [
            row["_batch_id"]
            for row in indexed.select("_batch_id").distinct().orderBy("_batch_id").collect()
        ]
        for batch_id in batch_ids:
            batch_df = indexed.filter(F.col("_batch_id") == batch_id).drop("_batch_id")
            if not batch_df.isEmpty():
                yield batch_df

    def _build_citation_representation_map(self, citations_linker: DataFrame) -> DataFrame:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to build citation representation map")
        return citations_linker.select(
            F.col(self.entity_field_name).alias("_linker_citation_text"),
            F.col(SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME).alias("unique_id_l"),
        )

    def _build_voice_lookup(self, voices: Optional[DataFrame] = None) -> DataFrame:
        """Map each linker voice id to every (name, normalized_name, voice) sharing its text.

        The linker scores one representative row per distinct voice text
        (``force_unique``), so a voice text shared by several names would
        otherwise credit only the representative's name. Joining through the
        voice text gives the score to all of them.
        """
        voices_df = voices if voices is not None else self.voices
        if voices_df is None:
            raise ValueError("voices is required")
        id_col = (
            SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME
            if SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME in voices_df.columns
            else "id"
        )
        field_r = self._field_r()
        representative = voices_df.select(
            F.col(id_col).alias("unique_id_r"),
            F.col(field_r).alias("_voice_text"),
        )
        names_by_text = voices_df.select(
            F.col(field_r).alias("_voice_text"),
            "name",
            "normalized_name",
            F.col(field_r).alias("voice"),
        ).dropDuplicates(["_voice_text", "normalized_name"])
        return representative.join(names_by_text, on="_voice_text", how="inner").drop(
            "_voice_text"
        )

    def _predictions_to_spark_dataframe(self, predictions) -> DataFrame:
        if hasattr(predictions, "as_spark_dataframe"):
            return predictions.as_spark_dataframe()
        if isinstance(predictions, DataFrame):
            return predictions
        raise TypeError("predictions must be a SplinkDataFrame or Spark DataFrame")

    def _best_predictions_per_name(
        self, predictions, voices: Optional[DataFrame] = None
    ) -> DataFrame:
        predictions_df = self._predictions_to_spark_dataframe(predictions)
        voice_lookup = self._build_voice_lookup(voices)
        clashing = [c for c in ("name", "normalized_name", "voice") if c in predictions_df.columns]
        if clashing:
            predictions_df = predictions_df.drop(*clashing)
        enriched = predictions_df.join(voice_lookup, on="unique_id_r", how="inner")
        window = Window.partitionBy("unique_id_l", "normalized_name").orderBy(
            F.desc("match_probability"), F.col("unique_id_r")
        )
        return (
            enriched.withColumn("_rank", F.row_number().over(window))
            .filter(F.col("_rank") == 1)
            .drop("_rank")
        )

    def _metric_columns_for_expanded_join(
        self, best_by_name: DataFrame, pair_cols: set[str]
    ) -> List[str]:
        join_keys = {"unique_id_l", "normalized_name"}
        metric_cols: List[str] = []
        for field in best_by_name.schema.fields:
            name = field.name
            if name in join_keys or name in pair_cols:
                continue
            if isinstance(field.dataType, ArrayType):
                continue
            if name.endswith("_l") or (name.endswith("_r") and name != "unique_id_r"):
                continue
            metric_cols.append(name)
        return metric_cols

    def predictions_per_text(
        self,
        predictions,
        citations_linker: DataFrame,
        voices: Optional[DataFrame] = None,
        top_n_per_text: Optional[int] = DEFAULT_TOP_N_PER_TEXT,
    ) -> DataFrame:
        """Best names per unique citation text: one row per (text, normalized_name).

        The text column is named like ``field_l`` so it joins straight back to
        the citations. Each name carries its best-scoring voice (including
        voices shared with other names). Only the ``top_n_per_text`` names with
        the highest ``match_probability`` are kept (``None`` keeps all).
        """
        if top_n_per_text is not None and top_n_per_text <= 0:
            raise ValueError("top_n_per_text must be positive or None")
        field_l = self._field_l()
        best_by_name = self._best_predictions_per_name(predictions, voices=voices)
        citation_map = self._build_citation_representation_map(citations_linker).withColumnRenamed(
            "_linker_citation_text", field_l
        )
        metric_cols = self._metric_columns_for_expanded_join(best_by_name, {field_l, "name"})
        per_text = best_by_name.join(citation_map, on="unique_id_l", how="inner").select(
            field_l, "normalized_name", "name", *metric_cols
        )
        if top_n_per_text is None:
            return per_text
        rank_window = Window.partitionBy(field_l).orderBy(
            F.col("match_probability").desc_nulls_last(), F.col("normalized_name")
        )
        return (
            per_text.withColumn("_rank", F.row_number().over(rank_window))
            .filter(F.col("_rank") <= top_n_per_text)
            .drop("_rank")
        )

    def expand_text_predictions(
        self,
        text_predictions: DataFrame,
        citations: Optional[DataFrame] = None,
    ) -> DataFrame:
        """Join text-level predictions back onto every citation with that text.

        Left join: citations whose text has no prediction (null, blank or not
        yet scored) keep one row with null ``normalized_name`` / probability.
        """
        citations_df = _as_spark_df(citations) if citations is not None else self.citations
        if citations_df is None:
            raise ValueError("citations is required to expand text predictions")
        field_l = self._field_l()
        clashing = [
            c for c in text_predictions.columns if c != field_l and c in citations_df.columns
        ]
        if clashing:
            text_predictions = text_predictions.drop(*clashing)
        return citations_df.join(text_predictions, on=field_l, how="left")

    def expand_predictions(
        self,
        predictions=None,
        citations_linker: Optional[DataFrame] = None,
        citations: Optional[DataFrame] = None,
        voices: Optional[DataFrame] = None,
        top_n_per_text: Optional[int] = DEFAULT_TOP_N_PER_TEXT,
    ) -> DataFrame:
        """Splink predictions → best names per text → one row per citation × kept name."""
        citations_linker = _as_spark_df(citations_linker)
        citations = _as_spark_df(citations)
        voices = _as_spark_df(voices)
        if predictions is None:
            predictions = self.predictions
        if predictions is None:
            raise ValueError("predictions is required; call predict() first or pass predictions")
        if self.citations is None or self.voices is None:
            raise ValueError("citations and voices are required to expand predictions")

        citations_df = citations if citations is not None else self.citations
        if citations_linker is None:
            citations_linker, _ = self._prepare_citations_and_voices_for_linking(citations_df)

        voices_df = voices if voices is not None else self.voices
        self.text_predictions = self.predictions_per_text(
            predictions, citations_linker, voices=voices_df, top_n_per_text=top_n_per_text
        )
        result = self.expand_text_predictions(self.text_predictions, citations_df)
        self.expanded_predictions = result
        return result

    def _scored_reviewed_predictions(
        self,
        expanded_predictions: Optional[DataFrame] = None,
        threshold_match_probability: float = 0.65,
    ) -> DataFrame:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to score reviewed predictions")
        if self.reviewed_data is None:
            raise ValueError("reviewed_data is required to score reviewed predictions")

        expanded = (
            expanded_predictions
            if expanded_predictions is not None
            else self.expanded_predictions
        )
        if expanded is None:
            raise ValueError(
                "expanded_predictions is required; call predict() first or pass expanded_predictions"
            )
        if "temp_key" not in expanded.columns:
            raise ValueError("expanded_predictions must include temp_key")
        if "normalized_name" not in expanded.columns:
            raise ValueError("expanded_predictions must include normalized_name")
        if "match_probability" not in expanded.columns:
            raise ValueError("expanded_predictions must include match_probability")

        rev_field_name = f"rev_{self.entity_field_name}"
        reviewed = self.reviewed_data.filter(
            F.col(rev_field_name).isNotNull() & ~F.col(rev_field_name).startswith("#")
        ).select("temp_key", F.col(rev_field_name).alias("y_true"))

        labeled = expanded.join(reviewed, on="temp_key", how="inner")
        rank_window = Window.partitionBy("temp_key").orderBy(
            F.col("match_probability").desc_nulls_last(),
            F.col("normalized_name"),
        )
        return (
            labeled.withColumn("_rank", F.row_number().over(rank_window))
            .filter(F.col("_rank") == 1)
            .drop("_rank")
            .withColumn(
                "y_pred",
                F.when(
                    F.col("match_probability") >= F.lit(threshold_match_probability),
                    F.col("normalized_name"),
                ).otherwise(F.lit("NONE")),
            )
        )

    def comparison_partial_weights(
        self, linker: Optional[Linker] = None
    ) -> Tuple[float, List[Tuple[str, Dict[int, float]]]]:
        """Partial match weights of the trained model, per comparison and level.

        Returns ``(prior_weight, [(output_column_name, {gamma: log2 BF}), ...])``
        where ``prior_weight`` is ``log2(λ / (1 - λ))``. The level weights are
        the ones Splink uses in ``predict`` (untrained levels fall back to
        Splink's default m/u, null levels weigh 0), so for a scored pair
        ``prior_weight + Σ weight[gamma_<comparison>] == match_weight``.
        """
        linker = linker if linker is not None else self.linker
        if linker is None:
            raise ValueError("A trained linker is required; call load_model() or generate_training() first")
        settings = linker._settings_obj
        lam = settings._probability_two_random_records_match
        prior_weight = math.log2(lam / (1.0 - lam))
        per_comparison: List[Tuple[str, Dict[int, float]]] = []
        for comparison in settings.comparisons:
            weights: Dict[int, float] = {}
            for level in comparison.comparison_levels:
                weights[level.comparison_vector_value] = (
                    0.0 if level.is_null_level else level._log2_bayes_factor
                )
            per_comparison.append((comparison.output_column_name, weights))
        return prior_weight, per_comparison

    def with_comparison_partial_weights(
        self,
        df: DataFrame,
        linker: Optional[Linker] = None,
        prefix: str = PARTIAL_WEIGHT_PREFIX,
    ) -> Tuple[DataFrame, List[str]]:
        """Add ``<prefix><comparison>`` columns: each comparison's partial weight.

        Uses the stored ``gamma_<comparison>`` columns, so no rescoring is
        needed. Comparisons whose gamma column is missing are skipped. Returns
        the frame and the added column names (in model order).
        """
        _, per_comparison = self.comparison_partial_weights(linker)
        added: List[str] = []
        for output_name, weights in per_comparison:
            gamma_col = f"gamma_{output_name}"
            if gamma_col not in df.columns:
                continue
            expr = None
            for gamma, weight in sorted(weights.items()):
                cond = F.col(gamma_col) == F.lit(gamma)
                expr = F.when(cond, F.lit(weight)) if expr is None else expr.when(cond, F.lit(weight))
            weight_col = f"{prefix}{output_name}"
            df = df.withColumn(weight_col, expr)
            added.append(weight_col)
        return df, added

    def confusion_matrix_from_reviewed(
        self,
        expanded_predictions: Optional[DataFrame] = None,
        threshold_match_probability: float = 0.65,
    ) -> DataFrame:
        """Build a confusion matrix from expanded predictions and reviewed labels.

        For each reviewed citation (joined on temp_key), picks the normalized_name
        with the highest match_probability. If that maximum is below
        threshold_match_probability, the prediction is recorded as "NONE".
        """
        scored = self._scored_reviewed_predictions(
            expanded_predictions=expanded_predictions,
            threshold_match_probability=threshold_match_probability,
        )
        return (
            scored.groupBy("y_true", "y_pred")
            .agg(F.count("*").alias("count"))
            .orderBy("y_true", "y_pred")
        )

    def confusion_outcome_summary_from_reviewed(
        self,
        expanded_predictions: Optional[DataFrame] = None,
        threshold_match_probability: float = 0.65,
        include_comparison_weights: Optional[bool] = None,
    ) -> DataFrame:
        """Summarize reviewed predictions as ++, +-, -+ and -- outcome rates.

        With ``include_comparison_weights`` (default: whenever a trained linker
        is loaded and the predictions carry ``gamma_*`` columns) each outcome row
        also gets the mean partial match weight of every comparison for the
        top-ranked candidate (``w_<comparison>``), the constant prior weight
        (``w_prior``) and the mean ``match_weight``; per row, ``w_prior`` plus
        the ``w_*`` columns add up to ``match_weight``. A comparison that weighs
        about the same in ``++`` and ``-+`` does not help tell right from wrong.
        """
        scored = self._scored_reviewed_predictions(
            expanded_predictions=expanded_predictions,
            threshold_match_probability=threshold_match_probability,
        )
        if include_comparison_weights is None:
            include_comparison_weights = self.linker is not None and any(
                c.startswith("gamma_") for c in scored.columns
            )
        weight_cols: List[str] = []
        prior_weight = None
        if include_comparison_weights:
            prior_weight, _ = self.comparison_partial_weights()
            scored, weight_cols = self.with_comparison_partial_weights(scored)
        outcomes = scored.withColumn("outcome", self._outcome_expr())
        aggs = [F.count("*").alias("count")]
        if include_comparison_weights:
            if "match_weight" in outcomes.columns:
                aggs.append(F.round(F.avg("match_weight"), 2).alias("match_weight"))
            aggs.append(F.lit(round(prior_weight, 2)).alias(f"{PARTIAL_WEIGHT_PREFIX}prior"))
            aggs.extend(F.round(F.avg(c), 2).alias(c) for c in weight_cols)
        counts = outcomes.groupBy("outcome").agg(*aggs)
        total = outcomes.count()
        counts = counts.withColumn(
            "pct", F.round(F.col("count") / F.lit(total) * F.lit(100.0), 2)
        )
        ordered = ["outcome", "count", "pct"] + [
            c for c in counts.columns if c not in ("outcome", "count", "pct")
        ]
        return counts.select(*ordered).orderBy("outcome")

    @staticmethod
    def _outcome_expr(y_pred: str = "y_pred"):
        """++ right entity, +- abstained (NONE), -+ wrong entity, -- both NONE."""
        return (
            F.when(F.col("y_true") == F.col(y_pred), F.lit("++"))
            .when(F.col(y_pred) == F.lit("NONE"), F.lit("+-"))
            .when(F.col("y_true") != F.col(y_pred), F.lit("-+"))
            .otherwise(F.lit("--"))
        )

    def threshold_sweep_from_reviewed(
        self,
        expanded_predictions: Optional[DataFrame] = None,
        thresholds: Optional[List[float]] = None,
    ) -> DataFrame:
        """Outcome counts of the reviewed citations for several probability thresholds.

        The top-ranked candidate of each citation does not depend on the
        threshold, so it is picked once and every threshold only moves the
        ++/-+ vs +- cut. One row per threshold with counts and percentages of
        ``++``, ``+-`` and ``-+`` (default thresholds 0.10, 0.15, … 0.95).
        """
        if thresholds is None:
            thresholds = [round(0.05 * i, 2) for i in range(2, 20)]
        if not thresholds:
            raise ValueError("thresholds must not be empty")
        top = self._scored_reviewed_predictions(
            expanded_predictions=expanded_predictions, threshold_match_probability=0.0
        ).select("temp_key", "y_true", "normalized_name", "match_probability")
        session = self._ensure_spark_session()
        thresholds_df = session.createDataFrame(
            [(float(t),) for t in sorted(set(thresholds))], ["threshold"]
        )
        swept = (
            top.crossJoin(F.broadcast(thresholds_df))
            .withColumn(
                "_y_pred",
                F.when(
                    F.col("match_probability") >= F.col("threshold"), F.col("normalized_name")
                ).otherwise(F.lit("NONE")),
            )
            .withColumn("outcome", self._outcome_expr("_y_pred"))
        )
        codes = (("++", "ok"), ("+-", "abstained"), ("-+", "wrong"))
        aggs = [F.count("*").alias("total")]
        aggs.extend(
            F.sum(F.when(F.col("outcome") == code, 1).otherwise(0)).alias(f"n_{name}")
            for code, name in codes
        )
        result = swept.groupBy("threshold").agg(*aggs)
        for _, name in codes:
            result = result.withColumn(
                f"pct_{name}", F.round(F.col(f"n_{name}") / F.col("total") * 100.0, 2)
            )
        return result.drop("total").orderBy("threshold")

    def comparison_levels_by_outcome(
        self,
        expanded_predictions: Optional[DataFrame] = None,
        threshold_match_probability: float = 0.65,
        candidate: Literal["top", "true"] = "top",
        linker: Optional[Linker] = None,
    ) -> DataFrame:
        """How often each comparison level fires, per outcome (++, +-, -+).

        ``candidate="top"`` looks at the top-ranked candidate (the one the
        outcome is about); ``candidate="true"`` at the reviewed voice itself,
        to see which comparisons fail to recognise it. In that mode citations
        whose true voice is not among the stored candidates count under level
        ``"(not stored)"``. Columns: comparison, outcome, gamma, level, weight
        (partial match weight in bits), count, pct (of the outcome's citations).
        """
        if candidate not in ("top", "true"):
            raise ValueError("candidate must be 'top' or 'true'")
        linker = linker if linker is not None else self.linker
        if linker is None:
            raise ValueError("A trained linker is required; call load_model() or generate_training() first")
        scored = self._scored_reviewed_predictions(
            expanded_predictions=expanded_predictions,
            threshold_match_probability=threshold_match_probability,
        ).withColumn("outcome", self._outcome_expr())

        comparisons = linker._settings_obj.comparisons
        gamma_cols = [
            f"gamma_{c.output_column_name}"
            for c in comparisons
            if f"gamma_{c.output_column_name}" in scored.columns
        ]
        if not gamma_cols:
            raise ValueError("predictions carry no gamma_* columns for the model comparisons")

        if candidate == "top":
            rows = scored.select("temp_key", "outcome", *gamma_cols)
        else:
            expanded = (
                expanded_predictions
                if expanded_predictions is not None
                else self.expanded_predictions
            )
            true_rows = (
                expanded.join(scored.select("temp_key", "y_true"), on="temp_key", how="inner")
                .filter(F.col("normalized_name") == F.col("y_true"))
                .dropDuplicates(["temp_key"])
                .select("temp_key", *gamma_cols)
            )
            rows = scored.select("temp_key", "outcome").join(true_rows, on="temp_key", how="left")

        long_rows = None
        for comparison in comparisons:
            gamma_col = f"gamma_{comparison.output_column_name}"
            if gamma_col not in gamma_cols:
                continue
            part = rows.select(
                "outcome",
                F.lit(comparison.output_column_name).alias("comparison"),
                F.col(gamma_col).alias("gamma"),
            )
            long_rows = part if long_rows is None else long_rows.unionByName(part)

        session = self._ensure_spark_session()
        level_rows = [
            (
                comparison.output_column_name,
                level.comparison_vector_value,
                level.label_for_charts,
                0.0 if level.is_null_level else round(level._log2_bayes_factor, 2),
            )
            for comparison in comparisons
            for level in comparison.comparison_levels
        ]
        levels_df = session.createDataFrame(
            level_rows, "comparison string, gamma int, level string, weight double"
        )
        totals = scored.groupBy("outcome").agg(F.count("*").alias("_outcome_total"))
        counts = long_rows.groupBy("outcome", "comparison", "gamma").agg(
            F.count("*").alias("count")
        )
        return (
            counts.join(F.broadcast(levels_df), on=["comparison", "gamma"], how="left")
            .join(totals, on="outcome", how="inner")
            .withColumn(
                "level", F.coalesce(F.col("level"), F.lit("(not stored)"))
            )
            .withColumn("pct", F.round(F.col("count") / F.col("_outcome_total") * 100.0, 2))
            .select("comparison", "outcome", "gamma", "level", "weight", "count", "pct")
            .orderBy("comparison", "outcome", F.col("gamma").desc_nulls_last())
        )

    def abstained_reviewed_predictions_detail(
        self,
        expanded_predictions: Optional[DataFrame] = None,
        threshold_match_probability: float = 0.65,
    ) -> DataFrame:
        """Return citation x voice rows for reviewed predictions abstained as NONE (+-).

        Each abstained citation (y_pred == NONE) is expanded with every candidate
        normalized_name and its match_probability, plus the reviewed y_true label.
        """
        scored = self._scored_reviewed_predictions(
            expanded_predictions=expanded_predictions,
            threshold_match_probability=threshold_match_probability,
        )
        abstained = scored.filter(F.col("y_pred") == F.lit("NONE")).select(
            "temp_key",
            "y_true",
            F.col("match_probability").alias("max_match_probability"),
        )

        expanded = (
            expanded_predictions
            if expanded_predictions is not None
            else self.expanded_predictions
        )
        if expanded is None:
            raise ValueError(
                "expanded_predictions is required; call predict() first or pass expanded_predictions"
            )

        citation_col = self._field_l()
        if citation_col not in expanded.columns and "citation" in expanded.columns:
            citation_col = "citation"

        rank_window = Window.partitionBy("temp_key").orderBy(
            F.col("match_probability").desc_nulls_last(),
            F.col("normalized_name"),
        )
        joined = (
            expanded.join(abstained, on="temp_key", how="inner")
            .withColumn("is_true_voice", F.col("normalized_name") == F.col("y_true"))
            .withColumn("voice_rank", F.row_number().over(rank_window))
        )
        select_exprs = []
        if "id" in joined.columns:
            select_exprs.append(F.col("id"))
        select_exprs.append(F.col("temp_key"))
        if citation_col in joined.columns:
            select_exprs.append(F.col(citation_col).alias("citation"))
        select_exprs.extend(
            [
                F.col("y_true"),
                F.col("normalized_name"),
                F.col("name"),
                F.col("voice"),
                F.col("match_probability"),
                F.col("max_match_probability"),
                F.col("is_true_voice"),
                F.col("voice_rank"),
            ]
        )
        return joined.select(*select_exprs).orderBy("temp_key", "voice_rank")

    def _unregister_input_tables(self) -> None:
        session = self._ensure_spark_session()
        for alias in self._input_table_aliases():
            try:
                session.catalog.dropTempView(alias)
            except Exception:
                pass

    def _resolve_linker_settings(self, linker_or_model_path: Union[str, Linker]) -> Union[str, dict[str, Any]]:
        if isinstance(linker_or_model_path, str):
            return linker_or_model_path
        if isinstance(linker_or_model_path, Linker):
            return linker_or_model_path._settings_obj.as_dict()
        raise TypeError("linker_or_model_path must be a model path string or a Splink Linker instance")

    def predict(
        self,
        linker_or_model_path: Union[str, Linker],
        threshold_match_probability: Optional[float] = None,
        threshold_match_weight: Optional[float] = None,
        expand: bool = True,
        citations_batch: Optional[DataFrame] = None,
        citations_for_expand: Optional[DataFrame] = None,
        voices_linker: Optional[DataFrame] = None,
        voices_for_expand: Optional[DataFrame] = None,
        voices_for_linking: Optional[DataFrame] = None,
        top_n_per_text: Optional[int] = DEFAULT_TOP_N_PER_TEXT,
    ):
        citations_batch = _as_spark_df(citations_batch)
        citations_for_expand = _as_spark_df(citations_for_expand)
        voices_for_expand = _as_spark_df(voices_for_expand)
        predictions, citations_linker = self._run_splink(
            linker_or_model_path,
            threshold_match_probability=threshold_match_probability,
            threshold_match_weight=threshold_match_weight,
            citations_batch=citations_batch,
            voices_linker=voices_linker,
            voices_for_linking=voices_for_linking,
        )
        if expand:
            expand_citations = (
                citations_for_expand if citations_for_expand is not None else citations_batch
            )
            return self.expand_predictions(
                predictions,
                citations_linker=citations_linker,
                citations=expand_citations,
                voices=voices_for_expand,
                top_n_per_text=top_n_per_text,
            )
        return predictions

    def _run_splink(
        self,
        linker_or_model_path: Union[str, Linker],
        threshold_match_probability: Optional[float] = None,
        threshold_match_weight: Optional[float] = None,
        citations_batch: Optional[DataFrame] = None,
        voices_linker: Optional[DataFrame] = None,
        voices_for_linking: Optional[DataFrame] = None,
    ):
        """Run Splink inference; return ``(predictions, citations_linker)``."""
        session = self._ensure_spark_session()
        settings = self._resolve_linker_settings(linker_or_model_path)
        citations_batch = _as_spark_df(citations_batch)
        voices_linker = _as_spark_df(voices_linker)
        voices_for_linking = _as_spark_df(voices_for_linking)

        if citations_batch is not None and voices_linker is not None:
            citations_linker = self._prepare_citations_for_linking(
                citations_batch,
                voices_linker,
                voices=voices_for_linking,
            )
        elif citations_batch is not None:
            citations_linker, voices_linker = self._prepare_citations_and_voices_for_linking(
                citations_batch
            )
        else:
            citations_linker, voices_linker = self._prepare_citations_and_voices_for_linking()

        self._unregister_input_tables()
        # Splink's Java UDFs live in the session registry: register them only once.
        self.linker = Linker(
            [citations_linker, voices_linker],
            settings,
            db_api=SparkAPI(
                spark_session=session,
                register_udfs_automatically=not self._splink_udfs_registered,
            ),
            input_table_aliases=self._input_table_aliases(),
        )
        self._splink_udfs_registered = True
        self.predictions = self.linker.inference.predict(
            threshold_match_probability=threshold_match_probability,
            threshold_match_weight=threshold_match_weight,
        )
        return self.predictions, citations_linker

    def _finish_batches(self, text_predictions: DataFrame, expand: bool) -> DataFrame:
        self.text_predictions = text_predictions
        self.expanded_predictions = None
        if expand:
            self.expanded_predictions = self.expand_text_predictions(text_predictions)
            return self.expanded_predictions
        return text_predictions

    def predict_in_batches(
        self,
        linker_or_model_path: Union[str, Linker],
        max_pairs_per_batch: int = 1_750_000,
        expand: bool = True,
        output_dir: Optional[str] = None,
        output_storage: BatchOutputStorage = "auto",
        max_batches: Optional[int] = None,
        threshold_match_probability: Optional[float] = None,
        threshold_match_weight: Optional[float] = None,
        top_n_per_text: Optional[int] = DEFAULT_TOP_N_PER_TEXT,
    ) -> DataFrame:
        """Score unique citation texts against voices in batches.

        Each batch stores, per unique text, its ``top_n_per_text`` best names
        (see :meth:`predictions_per_text`); with ``output_dir`` it also records
        the names it was scored against, so a rerun only scores new texts or
        texts missing new voices. Returns per-citation rows when ``expand``
        (also kept in ``expanded_predictions``), otherwise the text-level rows;
        both cases set ``text_predictions``.
        """
        if self.citations is None:
            raise ValueError("citations is required")
        if self.voices is None:
            raise ValueError("voices is required")

        field_l = self._field_l()
        texts_to_process = self._unique_citation_texts()
        voices_to_process = self.voices
        start_batch_index = 0
        storage_kind = (
            self._batch_storage_kind(output_dir, output_storage) if output_dir else None
        )

        if output_dir:
            scored_texts, scored_names = self._load_scoring_coverage(output_dir, output_storage)
            texts_to_process, voices_to_process = self._pending_texts_and_voices(
                texts_to_process, scored_texts, scored_names
            )
            if texts_to_process.limit(1).count() == 0:
                print("All citation texts already scored against every voice; skipping prediction.")
                if scored_texts is not None:
                    return self._finish_batches(
                        self.ensure_text_predictions(output_dir, output_storage, reload=True),
                        expand,
                    )
                raise ValueError("No citation batches to process")
            start_batch_index = self._next_batch_index(output_dir, output_storage)

        # Freeze the pending inputs once. Left lazy, every batch re-evaluates the
        # texts x voices anti-join against the batch table, which grows with
        # each written batch, so per-batch time increases linearly.
        self._ensure_spark_session()
        texts_to_process = LinkerPreprocessCache._materialize(texts_to_process)
        voices_to_process = LinkerPreprocessCache._materialize(voices_to_process)

        voice_count = self._linker_voice_count(voices_to_process)
        citation_batch_size = self._citation_batch_size_from_max_pairs(
            max_pairs_per_batch, voice_count
        )
        pairs_per_batch = citation_batch_size * voice_count
        print(
            f"Citation text batch size: {citation_batch_size} "
            f"({voice_count} unique linker voices, up to {pairs_per_batch} pairs per batch)"
        )

        voices_linker = self._warm_preprocess_cache(texts_to_process, voices_to_process)
        scored_names = voices_to_process.select("normalized_name").distinct()
        batch_results: List[DataFrame] = []
        wrote_batches = False

        for batch_index, batch_df in enumerate(
            self._iter_citation_batches(citation_batch_size, texts_to_process, key_col=field_l)
        ):
            if max_batches is not None and batch_index >= max_batches:
                break

            print(
                f"Processing citation text batch {batch_index + 1} "
                f"(size up to {citation_batch_size})..."
            )
            predictions, citations_linker = self._run_splink(
                linker_or_model_path,
                threshold_match_probability=threshold_match_probability,
                threshold_match_weight=threshold_match_weight,
                citations_batch=batch_df,
                voices_linker=voices_linker,
                voices_for_linking=voices_to_process,
            )
            batch_result = self.predictions_per_text(
                predictions,
                citations_linker,
                voices=voices_to_process,
                top_n_per_text=top_n_per_text,
            )

            if output_dir:
                batch_location = self._write_batch(
                    batch_result,
                    output_dir,
                    storage_kind,
                    start_batch_index + batch_index,
                    scored_names=scored_names,
                )
                wrote_batches = True
                print(f"  Wrote batch {start_batch_index + batch_index} to {batch_location}")
            else:
                batch_results.append(batch_result)

        if output_dir and wrote_batches:
            combined = self.ensure_text_predictions(output_dir, output_storage, reload=True)
        elif batch_results:
            combined = batch_results[0]
            for batch_result_df in batch_results[1:]:
                combined = combined.unionByName(batch_result_df, allowMissingColumns=True)
            combined = self._dedupe_text_predictions(combined)
        else:
            raise ValueError("No citation batches to process")

        return self._finish_batches(combined, expand)

    def get_citations_for_training(self) -> DataFrame:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to filter citations for training")
        if self.citations is None:
            raise ValueError("citations is required to filter citations for training")
        if self.reviewed_data is None:
            raise ValueError("reviewed_data is required to filter citations for training")

        rev_field_name = f"rev_{self.entity_field_name}"
        citations_for_training = (
            self.citations.alias("a")
            .join(
                F.broadcast(
                    self.reviewed_data.filter(
                        F.col(rev_field_name).isNotNull() & ~F.col(rev_field_name).startswith("#")
                    )
                ).alias("b"),
                on="temp_key",
                how="inner",
            )
            .select("a.*")
        )
        return citations_for_training

    def generate_training(self) -> Linker:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to generate training algorithms")
        if self.citations is None:
            raise ValueError("citations is required to generate training")
        if self.voices is None:
            raise ValueError("voices is required to generate training")

        session = self._ensure_spark_session()
        self.calculate_algorithms(self.entity_field_name)

        citations_linker = self.get_citations_for_training()
        citations_linker = SimilarityAlgorithm.force_unique(citations_linker, self._field_l())
        voices_linker = self._warm_preprocess_cache(citations_linker, self.voices)
        cache = self._ensure_preprocess_cache()
        linker_cols = self.linker_columns_for_algorithms()
        citations_linker = cache.lookup_linker_rows(
            citations_linker,
            self._field_l(),
            self._field_l(),
            "citation",
            linker_cols,
        )

        df_pairs = self.get_pairs_for_training()
        df_labels = df_pairs.select(
            F.lit(self._field_l()).alias("source_dataset_l"),
            F.col("unique_id_l"),
            F.lit(self._field_r()).alias("source_dataset_r"),
            F.col("unique_id_r"),
            F.col("clerical_match_score"),
        )

        match_prior = self.resolve_match_prior()
        print(f"probability_two_random_records_match: {match_prior:.6g}")
        settings_creator = self.build_splink_settings_for_entity(
            probability_two_random_records_match=match_prior
        )

        # Splink refuses to register its input aliases (citation/voice) if a previous
        # Linker in this session (another entity, or a former batch) left them behind.
        self._unregister_input_tables()
        linker = Linker(
            [citations_linker, voices_linker],
            settings_creator,
            db_api=SparkAPI(spark_session=session),
            input_table_aliases=self._input_table_aliases(),
        )

        max_pairs_u_sampling = 1e6
        linker.table_management.register_table(df_labels, "training_labels", overwrite=True)
        linker.training.estimate_m_from_pairwise_labels("training_labels")
        linker.training.estimate_u_using_random_sampling(max_pairs=max_pairs_u_sampling)
        linker.training.estimate_parameters_using_expectation_maximisation(
            f"l.source_dataset = '{self.entity_cfg.get('field_l', 'citation')}' "
            f"and r.source_dataset = '{self.entity_cfg.get('field_r', 'voice')}'"
        )
        # EM with a blocking rule trains on a copy and leaves the global prior
        # alone; set it again so the saved model surely carries it.
        linker._settings_obj._probability_two_random_records_match = match_prior

        self.linker = linker
        return linker

    def _model_comparison_columns(self, model_path: str) -> set[str]:
        with open(model_path, encoding="utf-8") as f:
            settings_dict = json.load(f)
        cols: set[str] = set()
        if self.entity_field_name:
            cols.add(self.entity_field_name)
            cols.add(f"{self.entity_field_name}_dm_s")
        for comp in settings_dict.get("comparisons", []):
            cols.add(comp["output_column_name"])
        return cols

    def _is_stub_array_column(self, column_name: str) -> bool:
        lowered = column_name.lower()
        return "vector" in lowered or "embedding" in lowered

    def _stub_linker_input_tables(self, model_path: str) -> Tuple[DataFrame, DataFrame]:
        session = self._ensure_spark_session()
        comparison_columns = sorted(self._model_comparison_columns(model_path))
        unique_id_col = SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME
        source_dataset_col = SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME

        def build_stub_row(unique_id: str, source_dataset: str) -> Tuple[dict[str, Any], StructType]:
            row: dict[str, Any] = {
                unique_id_col: unique_id,
                source_dataset_col: source_dataset,
            }
            fields = [
                StructField(unique_id_col, StringType(), True),
                StructField(source_dataset_col, StringType(), True),
            ]
            for column_name in comparison_columns:
                if self._is_stub_array_column(column_name):
                    row[column_name] = []
                    fields.append(StructField(column_name, ArrayType(FloatType()), True))
                else:
                    row[column_name] = "stub"
                    fields.append(StructField(column_name, StringType(), True))
            return row, StructType(fields)

        citations_row, citations_schema = build_stub_row("stub_l", self._field_l())
        voices_row, voices_schema = build_stub_row("stub_r", self._field_r())
        citations_linker = session.createDataFrame([citations_row], citations_schema)
        voices_linker = session.createDataFrame([voices_row], voices_schema)
        return citations_linker, voices_linker

    def load_model(self, model_path: str) -> Linker:
        """Load a pre-trained Splink model from JSON into self.linker.

        Does not instantiate similarity algorithms or preprocess production data.
        Algorithms are prepared lazily when prediction runs via _ensure_algorithms_ready().
        """
        if not model_path:
            raise ValueError("model_path is required")
        if not os.path.isfile(model_path):
            raise ValueError(f"Model file not found: {model_path}")
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to load a model")
        if self.entity_cfg is None:
            raise ValueError("entity_cfg is required to load a model")

        self.model_path = model_path
        session = self._ensure_spark_session()
        citations_linker, voices_linker = self._stub_linker_input_tables(model_path)
        self._unregister_input_tables()
        linker = Linker(
            [citations_linker, voices_linker],
            model_path,
            db_api=SparkAPI(spark_session=session),
            input_table_aliases=self._input_table_aliases(),
        )
        self.linker = linker
        return linker

    def get_pairs_for_training(self) -> DataFrame:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to build training pairs")
        # if self.citations is None:
        #     raise ValueError("citations is required to build training pairs")
        # if self.voices is None:
        #     raise ValueError("voices is required to build training pairs")
        if self.reviewed_data is None:
            raise ValueError("reviewed_data is required to build training pairs")

        rev_field_name = f"rev_{self.entity_field_name}"
        df_sample = self.reviewed_data.filter(
            F.col(rev_field_name).isNotNull() & ~F.col(rev_field_name).startswith("#")
        )

        df_citations_ids = self.citations.select(
            F.col("id").alias("unique_id_l"),
            "temp_key",
        )
        df_voices_ids = self.voices.select(
            F.col("id").alias("unique_id_r"),
            F.col("normalized_name").alias(rev_field_name),
        )

        return (
            df_sample.join(df_citations_ids, on="temp_key", how="inner")
            .join(df_voices_ids, on=rev_field_name, how="inner")
            .select(F.col("unique_id_l"), F.col("unique_id_r"))
            .withColumn("clerical_match_score", F.lit(1.0))
        )

    @staticmethod
    def _comparison_levels_for_column(output_column_name: str, algo_levels: List[dict]) -> List[dict]:
        col = output_column_name
        levels = [
            {
                "sql_condition": f"{col}_l IS NULL OR {col}_r IS NULL",
                "label_for_charts": "Null",
                "is_null_level": True,
            },
            {
                "sql_condition": f"{col}_l = {col}_r",
                "label_for_charts": "Exact match",
            },
        ]
        levels.extend(algo_levels)
        levels.append({"sql_condition": "ELSE", "label_for_charts": "All other comparisons"})
        return levels

    @staticmethod
    def _get_comparison_specs_for_algorithm(algo: SimilarityAlgorithm) -> List[Tuple[str, List[dict]]]:
        if isinstance(algo, (SoundexAlgorithm, RootLevenshteinAlgorithm, TokenCoverageAlgorithm)):
            return [(algo.output_derived_col, algo.get_splink_configuration())]
        if isinstance(algo, PhoneticDmAlgorithm):
            levels = algo.get_splink_configuration()
            return [
                (algo.output_derived_col_p, [levels[0]]),
                (algo.output_name, levels[1:]),
            ]
        if isinstance(algo, AbstractEmbeddingModelAlgorithm):
            return [(algo.output_vector_col, algo.get_splink_configuration())]
        return [(algo.output_name, algo.get_splink_configuration())]

    def _match_prior_cfg(self) -> Dict[str, Any]:
        cfg = dict((self.entity_cfg or {}).get("match_prior") or {})
        unknown_keys = set(cfg) - set(_MATCH_PRIOR_KEYS)
        if unknown_keys:
            raise ValueError(
                f"Unknown match_prior keys: {', '.join(sorted(unknown_keys))}. "
                f"Valid keys: {', '.join(_MATCH_PRIOR_KEYS)}"
            )
        for key in _MATCH_PRIOR_KEYS:
            value = cfg.get(key)
            if value is not None and not 0.0 <= float(value) < 1.0:
                raise ValueError(f"match_prior.{key} must be in [0, 1), got {value!r}")
        explicit = cfg.get("probability_two_random_records_match")
        if explicit is not None and float(explicit) <= 0.0:
            raise ValueError("match_prior.probability_two_random_records_match must be > 0")
        return cfg

    def estimate_unknown_rate(self) -> Optional[float]:
        """Share of reviewed citations marked ``#`` (no entity can be determined).

        Counts reviewed rows (``rev_<entity_field_name>`` not null); ``None``
        when there is no reviewed data for this entity.
        """
        if self.reviewed_data is None or not self.entity_field_name:
            return None
        rev_field_name = f"rev_{self.entity_field_name}"
        if rev_field_name not in self.reviewed_data.columns:
            return None
        rev = F.col(rev_field_name)
        row = (
            self.reviewed_data.filter(rev.isNotNull())
            .agg(
                F.count(F.lit(1)).alias("reviewed"),
                F.sum(F.when(rev.startswith("#"), 1).otherwise(0)).alias("unknown"),
            )
            .first()
        )
        if row is None or not row["reviewed"]:
            return None
        return float(row["unknown"]) / float(row["reviewed"])

    def resolve_match_prior(self) -> float:
        """Splink's ``probability_two_random_records_match`` for this entity.

        ``entity_cfg.match_prior.probability_two_random_records_match`` is used
        as given. Otherwise ``(1 - unknown_rate) / N`` with ``N`` the number of
        voice names: a citation matches one of the N names unless it has no
        known entity. ``unknown_rate`` is ``match_prior.unknown_rate`` if set,
        else the ``#`` share of the reviewed citations, never below
        ``1 / (N + 1)`` (one extra "none of them" option, to avoid optimism).
        """
        cfg = self._match_prior_cfg()
        explicit = cfg.get("probability_two_random_records_match")
        if explicit is not None:
            return float(explicit)
        if self.voices is None:
            raise ValueError("voices is required to derive the match prior")
        n_names = self.voices.select("normalized_name").distinct().count()
        if n_names == 0:
            raise ValueError("voices has no names to derive the match prior")
        floor = 1.0 / (n_names + 1)
        unknown_rate = cfg.get("unknown_rate")
        if unknown_rate is None:
            estimated = self.estimate_unknown_rate()
            unknown_rate = floor if estimated is None else max(estimated, floor)
        return (1.0 - float(unknown_rate)) / n_names

    def build_splink_settings_for_entity(
        self, probability_two_random_records_match: Optional[float] = None
    ) -> SettingsCreator:
        if not self.algorithms:
            raise ValueError("algorithms is required; call calculate_algorithms() first")

        column_to_levels: Dict[str, List[dict]] = defaultdict(list)
        for algo in self.algorithms:
            for col, levels in self._get_comparison_specs_for_algorithm(algo):
                column_to_levels[col].extend(levels)

        comparisons = []
        for col, levels in column_to_levels.items():
            comparisons.append(
                {
                    "output_column_name": col,
                    "comparison_levels": self._comparison_levels_for_column(col, levels),
                }
            )

        extra = {}
        if probability_two_random_records_match is not None:
            extra["probability_two_random_records_match"] = probability_two_random_records_match
        return SettingsCreator(
            link_type="link_only",
            unique_id_column_name=SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME,
            source_dataset_column_name=SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME,
            comparisons=comparisons,
            blocking_rules_to_generate_predictions=["1=1"],
            retain_matching_columns=True,
            **extra,
        )

    @staticmethod
    def _comparison_signature(settings_creator: SettingsCreator) -> List[Tuple[str, Tuple[str, ...]]]:
        """(output column, level SQL conditions) per comparison, ignoring m/u."""
        settings = settings_creator.get_settings("spark")
        return [
            (
                comparison.output_column_name,
                tuple(level.sql_condition for level in comparison.comparison_levels),
            )
            for comparison in settings.comparisons
        ]

    def model_config_mismatch(self, model_path: str) -> Optional[str]:
        """Why the saved model no longer matches the configured algorithms, or None.

        Compares comparisons and level conditions (algorithms, thresholds,
        parameters that end up in the SQL), not the trained m/u values. A model
        that does not match must be retrained: predicting with it would ask for
        columns or UDFs the current configuration no longer creates.
        """
        if not self.algorithms:
            if not self.entity_field_name:
                raise ValueError("entity_field_name is required to compare the model with the config")
            self.calculate_algorithms(self.entity_field_name)
        expected = self._comparison_signature(self.build_splink_settings_for_entity())
        saved = self._comparison_signature(SettingsCreator.from_path_or_dict(model_path))
        if expected == saved:
            return None
        expected_cols = [c for c, _ in expected]
        saved_cols = [c for c, _ in saved]
        removed = [c for c in saved_cols if c not in expected_cols]
        added = [c for c in expected_cols if c not in saved_cols]
        parts = []
        if removed:
            parts.append(f"comparisons no longer configured: {removed}")
        if added:
            parts.append(f"new comparisons: {added}")
        changed = [
            c for c, levels in expected if c in saved_cols and dict(saved)[c] != levels
        ]
        if changed:
            parts.append(f"changed levels in: {changed}")
        if not parts:
            parts.append("comparison order changed")
        return "; ".join(parts)

    def linker_columns_for_algorithms(self) -> list[str]:
        if not self.entity_field_name:
            raise ValueError("entity_field_name is required to resolve linker columns")
        if not self.algorithms:
            raise ValueError("algorithms is required; call calculate_algorithms() first")

        cols = [SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME, SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME, self.entity_field_name]
        seen = set(cols)
        for algo in self.algorithms:
            for col, _ in self._get_comparison_specs_for_algorithm(algo):
                if col not in seen:
                    cols.append(col)
                    seen.add(col)
            # dm_s is used in phonetic_dm cross-match SQL but is not a comparison output column
            dm_s_col = getattr(algo, "output_derived_col_s", None)
            if dm_s_col and dm_s_col not in seen:
                cols.append(dm_s_col)
                seen.add(dm_s_col)
        return cols
