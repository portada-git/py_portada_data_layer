"""
Similarity algorithms used by the PortADa entity linker (Splink).

Each registered ``SimilarityAlgorithm`` subclass compares two string columns
and produces Splink comparison levels. String metrics return a score in
``[0, 1]`` (1 = identical). Embedding models compare cosine similarity of
vectors.

Families:
- Edit / token similarity: Levenshtein, Jaro-Winkler, weighted mix, character n-grams,
  word coverage of the voice by the citation (TokenCoverage).
- Morphology: RootLevenshtein (truncate suffix, then Levenshtein).
- Phonetics: Soundex, Double Metaphone (spelling that sounds alike).
- Semantics: SentenceModel, SentenceTransformer, FastText, ByT5 (meaning, not spelling).
"""

import fcntl
import os
import re
import tempfile
import unicodedata
from abc import ABC, abstractmethod
from contextlib import contextmanager
from typing import Dict, Any, Tuple, Optional, Iterator, Union, List, Literal
import pandas as pd
import numpy as np
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.functions import pandas_udf
from portada_data_layer import TracedDataFrame
import torch
import importlib
import inspect

__SIMILARITY_ALGORITHMS = {}

def registry_to_portada_similarity_algorithms(cls):
    __SIMILARITY_ALGORITHMS[cls.__name__] = cls
    return cls

def register_all_module_classes_to_portada_similarity_algorithms(module_name):
    module = importlib.import_module(module_name)
    for name, obj in inspect.getmembers(module):
        if inspect.isclass(obj):
            registry_to_portada_similarity_algorithms(obj)


def instantiate_similarity_algorithms(name: str, col_a: str, col_b: str, output_name: str, thresholds: list, params: dict = None):
    if name in __SIMILARITY_ALGORITHMS:
        sim = __SIMILARITY_ALGORITHMS[name]
        return sim(col_a=col_a, col_b=col_b, output_name=output_name, thresholds=thresholds, **(params or {}))
    raise ValueError(f"Unknown similarity algorithm {name}")


def _normalize_text_value(text: Any) -> Optional[str]:
    if text is None:
        return None
    if isinstance(text, float):
        if pd.isna(text) or np.isnan(text):
            return None
        if text.is_integer():
            return str(int(text))
        return str(text)
    if isinstance(text, (int, np.integer)):
        return str(text)
    if not isinstance(text, str):
        text = str(text)
    text = text.strip()
    return text if text else None


def _levenshtein_distance(a: str, b: str) -> int:
    if a == b:
        return 0
    if not a:
        return len(b)
    if not b:
        return len(a)
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        curr = [i]
        for j, cb in enumerate(b, 1):
            cost = 0 if ca == cb else 1
            curr.append(min(prev[j] + 1, curr[j - 1] + 1, prev[j - 1] + cost))
        prev = curr
    return prev[-1]


def _levenshtein_ratio(a: Optional[str], b: Optional[str]) -> float:
    a = _normalize_text_value(a)
    b = _normalize_text_value(b)
    if a is None or b is None:
        return 0.0
    max_len = max(len(a), len(b), 1)
    return 1.0 - (_levenshtein_distance(a, b) / max_len)


def _extract_root(
    text: Optional[str], max_suffix_length: int, min_root_length: int
) -> Optional[str]:
    text = _normalize_text_value(text)
    if text is None:
        return None
    if len(text) <= min_root_length:
        return text
    root_len = max(len(text) - max_suffix_length, min_root_length)
    return text[:root_len]


def _root_column_expr(
    text_col: str, max_suffix_length: int, min_root_length: int
) -> F.Column:
    col = F.col(text_col)
    # substring() Python API only accepts int literals for length; use SQL expr instead.
    root_len_sql = (
        f"cast(greatest(length(`{text_col}`) - {max_suffix_length}, "
        f"{min_root_length}) as int)"
    )
    return F.when(
        F.length(col) <= F.lit(min_root_length),
        col,
    ).otherwise(
        F.expr(f"substring(`{text_col}`, 1, {root_len_sql})")
    )

def _portada_levenshtein_ratio(a: Optional[str], b: Optional[str], plur:list[str] = None) -> float:
    def longest_suffix_index(cad:str, lc:list[str]):
        candidats = [
            (i, s)
            for i, s in enumerate(lc)
            if cad.endswith(s)
        ]

        if not candidats:
            return None

        return max(candidats, key=lambda x: len(x[1]))[0]

    if plur is None:
        plur = ["os", "es", "s"]
    a = _normalize_text_value(a)
    b = _normalize_text_value(b)
    if a is None or b is None:
        return 0.0
    i = longest_suffix_index(a, plur)
    if i is not None:
        ca = a[:len(a)-len(plur[i])]
    else:
        ca = a
    i = longest_suffix_index(b, plur)
    if i is not None:
        cb = b[:len(b)-len(plur[i])]
    else:
        cb = b
    return _levenshtein_ratio(ca, cb)

def _char_ngrams(text: Optional[str], n: int) -> set[str]:
    text = _normalize_text_value(text)
    if text is None or n <= 0:
        return set()
    padded = f"  {text}  "
    if len(padded) < n:
        return set()
    return {padded[i : i + n] for i in range(len(padded) - n + 1)}


def _ngram_jaccard(a: Optional[str], b: Optional[str], n: int) -> float:
    grams_a = _char_ngrams(a, n)
    grams_b = _char_ngrams(b, n)
    if not grams_a or not grams_b:
        return 0.0
    intersection = len(grams_a & grams_b)
    union = len(grams_a | grams_b)
    return intersection / union if union else 0.0


DEFAULT_TOKEN_STOPWORDS = ("de", "del", "la", "las", "el", "los", "y", "e")


def _text_tokens(text: Optional[str], stopwords: frozenset = frozenset()) -> List[str]:
    """Lower-case, accent-free word tokens; stopwords dropped unless nothing else is left."""
    text = _normalize_text_value(text)
    if text is None:
        return []
    text = unicodedata.normalize("NFKD", text.lower())
    text = "".join(c for c in text if not unicodedata.combining(c))
    tokens = re.findall(r"[^\W_]+", text)
    content = [t for t in tokens if t not in stopwords]
    return content or tokens


def _token_coverage(
    citation: Optional[str],
    voice: Optional[str],
    min_token_similarity: float = 0.8,
    stopwords: frozenset = frozenset(DEFAULT_TOKEN_STOPWORDS),
) -> float:
    """Share of the voice's words found in the citation (asymmetric).

    Each voice word takes its best Levenshtein ratio against the citation
    words; ratios below ``min_token_similarity`` count as 0. The score is the
    mean over the voice words, so extra citation words (``goleta joven`` vs
    ``goleta``) cost nothing while missing voice words (``goleta`` vs
    ``bergantin goleta``) do.
    """
    voice_tokens = _text_tokens(voice, stopwords)
    citation_tokens = _text_tokens(citation, stopwords)
    if not voice_tokens or not citation_tokens:
        return 0.0
    total = 0.0
    for voice_token in voice_tokens:
        best = max(
            1.0 if voice_token == citation_token else _levenshtein_ratio(voice_token, citation_token)
            for citation_token in citation_tokens
        )
        if best >= min_token_similarity:
            total += best
    return total / len(voice_tokens)


def _dmetaphone_codes(text: Optional[str]) -> tuple[str, str]:
    text = _normalize_text_value(text)
    if text is None:
        return ("", "")
    import phonetics

    primary, secondary = phonetics.dmetaphone(text)
    return (primary or "", secondary or "")


def _dmetaphone_similarity(a: Optional[str], b: Optional[str]) -> float:
    a = _normalize_text_value(a)
    b = _normalize_text_value(b)
    if a is None or b is None:
        return 0.0
    codes_a = _dmetaphone_codes(a)
    codes_b = _dmetaphone_codes(b)
    all_a = {c for c in codes_a if c}
    all_b = {c for c in codes_b if c}
    if not all_a or not all_b:
        return 0.0
    if all_a & all_b:
        return 1.0
    best = 0.0
    for ca in all_a:
        for cb in all_b:
            best = max(best, _levenshtein_ratio(ca, cb))
    return best


def _enrich_with_distinct_expression(
    df: Union[DataFrame, TracedDataFrame], text_col: str, derived_col: str, expr: F.Column
) -> Union[DataFrame, TracedDataFrame]:
    unique_texts_df = df.select(F.col(text_col)).distinct()
    unique_with_derived = unique_texts_df.withColumn(derived_col, expr)
    return df.alias("a").join(unique_with_derived.alias("b"), on=text_col, how="left").select("a.*", f"b.{derived_col}")


_BYT5_CUDA_LOCK_PATH = os.path.join(tempfile.gettempdir(), "portada_byt5_cuda.lock")


@contextmanager
def _exclusive_cuda_lock(enabled: bool):
    """Serialize CUDA model load/inference across Spark Python workers."""
    if not enabled:
        yield
        return
    fd = os.open(_BYT5_CUDA_LOCK_PATH, os.O_CREAT | os.O_RDWR, 0o666)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _is_cuda_oom(exc: BaseException) -> bool:
    name = type(exc).__name__
    if name == "OutOfMemoryError":
        return True
    return isinstance(exc, RuntimeError) and "out of memory" in str(exc).lower()


def _byt5_embed_chunk(
    texts: List[str],
    tokenizer,
    model,
    device: str,
    max_length: int,
) -> List[List[float]]:
    """Encode one mini-batch of strings into L2-normalized ByT5 vectors."""
    inputs = tokenizer(
        texts,
        return_tensors="pt",
        padding=True,
        truncation=True,
        max_length=max_length,
    )
    inputs = {k: v.to(device) for k, v in inputs.items()}
    with torch.no_grad():
        out = model(**inputs)
    mask = inputs["attention_mask"].unsqueeze(-1).expand(out.last_hidden_state.size()).float()
    vecs = (out.last_hidden_state.float() * mask).sum(1) / mask.sum(1).clamp(min=1e-9)
    vecs = vecs.cpu().numpy()
    norms = np.linalg.norm(vecs, axis=1, keepdims=True)
    vecs = vecs / np.maximum(norms, 1e-10)
    return vecs.tolist()


def _byt5_embed_texts(
    texts: List[str],
    tokenizer,
    model,
    device: str,
    batch_size: int,
    max_length: int,
) -> List[List[float]]:
    """Encode texts in GPU-safe mini-batches, shrinking the batch on CUDA OOM."""
    if not texts:
        return []
    embeddings: List[List[float]] = []
    current_bs = max(1, int(batch_size))
    i = 0
    while i < len(texts):
        chunk = texts[i : i + current_bs]
        try:
            embeddings.extend(
                _byt5_embed_chunk(chunk, tokenizer, model, device, max_length)
            )
            i += current_bs
        except Exception as exc:
            if device != "cuda" or current_bs == 1 or not _is_cuda_oom(exc):
                raise
            if torch.cuda.is_available():
                torch.cuda.empty_cache()
            current_bs = max(1, current_bs // 2)
    return embeddings


def _normalize_spark_identifier(name: str) -> str:
    if name is None:
        return "_"
    name = name.strip()
    name = unicodedata.normalize("NFKD", name)
    name = name.encode("ascii", "ignore").decode("ascii")
    name = name.lower()
    name = re.sub(r"[^a-z0-9_]+", "_", name)
    name = re.sub(r"_+", "_", name)
    name = name.strip("_")
    if not name:
        name = "_"
    if re.match(r"^[0-9]", name):
        name = f"_{name}"
    return name


LinkerPreprocessSide = Literal["citation", "voice"]


class LinkerPreprocessCache:
    """Cache preprocessed algorithm columns keyed by unified output_name text."""

    def __init__(self, output_name: str) -> None:
        self.output_name = output_name
        self._citation_features: Optional[DataFrame] = None
        self._voice_features: Optional[DataFrame] = None
        self._udfs_registered = False

    def _features_for_side(self, side: LinkerPreprocessSide) -> Optional[DataFrame]:
        return self._citation_features if side == "citation" else self._voice_features

    def _set_features_for_side(self, side: LinkerPreprocessSide, df: DataFrame) -> None:
        if side == "citation":
            self._citation_features = df
        else:
            self._voice_features = df

    @staticmethod
    def _to_linker_base(df: DataFrame, field_col: str, output_name: str, source_dataset: str) -> DataFrame:
        uid = SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME
        src = SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME
        work = df
        if uid not in work.columns:
            work = work.withColumn(uid, F.col("id"))
        if src not in work.columns:
            work = work.withColumn(src, F.lit(source_dataset))
        return work.withColumn(output_name, F.col(field_col)).select(uid, src, output_name)

    @property
    def udfs_registered(self) -> bool:
        return self._udfs_registered

    def register_udfs(
        self,
        algorithms: List["SimilarityAlgorithm"],
        citation_seed: DataFrame,
        voice_seed: DataFrame,
    ) -> None:
        if self._udfs_registered or not algorithms:
            return
        citation_work = citation_seed.limit(1)
        voice_work = voice_seed.limit(1)
        for alg in algorithms:
            citation_work, voice_work = alg.pre_process_data(citation_work, voice_work)
        self._udfs_registered = True

    def _run_preprocess_pipeline(
        self,
        df_base: DataFrame,
        side: LinkerPreprocessSide,
        algorithms: List["SimilarityAlgorithm"],
        partner_seed: DataFrame,
    ) -> DataFrame:
        if side == "citation":
            work = df_base
            for alg in algorithms:
                work, _ = alg.pre_process_data(work, None)
            return work
        partner = partner_seed.limit(1)
        work = df_base
        for alg in algorithms:
            partner, work = alg.pre_process_data(partner, work)
        return work

    def _merge_feature_cache(
        self,
        existing: Optional[DataFrame],
        new_rows: DataFrame,
    ) -> DataFrame:
        if existing is None:
            return new_rows
        return existing.unionByName(new_rows, allowMissingColumns=True).dropDuplicates([self.output_name])

    @staticmethod
    def _materialize(df: DataFrame) -> DataFrame:
        """Compute the cache once and truncate its lineage.

        Without this the cache stays lazy: every prediction batch recomputes the
        embeddings and nests the previous plan (left_anti + union), so the plan
        grows per batch until Spark's driver heap is exhausted while analysing it.
        """
        if df.sparkSession.sparkContext.getCheckpointDir():
            return df.checkpoint(eager=True)
        return df.localCheckpoint(eager=True)

    def ensure_side_cached(
        self,
        df_raw: DataFrame,
        field_col: str,
        source_dataset: str,
        side: LinkerPreprocessSide,
        algorithms: List["SimilarityAlgorithm"],
        partner_seed: DataFrame,
    ) -> None:
        if not algorithms:
            return
        unique = SimilarityAlgorithm.force_unique(df_raw, field_col)
        base = self._to_linker_base(unique, field_col, self.output_name, source_dataset)
        # Null keys never match a join: they would be "missing" on every batch and
        # the lookup gives them null features anyway, so they are not cached.
        base = base.filter(F.col(self.output_name).isNotNull())
        cache = self._features_for_side(side)
        if cache is None:
            missing = base
        else:
            missing = base.join(cache.select(self.output_name), self.output_name, "left_anti")

        if missing.limit(1).count() == 0:
            return

        missing_keys = missing.select(self.output_name).distinct()
        to_compute = base.join(missing_keys, self.output_name, "inner")
        computed = self._run_preprocess_pipeline(to_compute, side, algorithms, partner_seed)
        derived_cols = [
            c
            for c in computed.columns
            if c
            not in (
                SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME,
                SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME,
                self.output_name,
            )
        ]
        new_cache_rows = computed.select(self.output_name, *derived_cols).dropDuplicates(
            [self.output_name]
        )
        self._set_features_for_side(
            side, self._materialize(self._merge_feature_cache(cache, new_cache_rows))
        )

    def lookup_linker_rows(
        self,
        df_raw: DataFrame,
        field_col: str,
        source_dataset: str,
        side: LinkerPreprocessSide,
        linker_cols: List[str],
    ) -> DataFrame:
        cache = self._features_for_side(side)
        if cache is None:
            raise ValueError(f"Preprocessor cache for side '{side}' is empty; call ensure_side_cached first")
        unique = SimilarityAlgorithm.force_unique(df_raw, field_col)
        base = self._to_linker_base(unique, field_col, self.output_name, source_dataset)
        derived_cols = [c for c in cache.columns if c != self.output_name]
        enriched = base.join(cache, on=self.output_name, how="left")
        return enriched.select(*linker_cols)


class SimilarityAlgorithm(ABC):
    """
    Base class for Splink comparison metrics.

    ``col_a`` / ``col_b`` are source columns on the two datasets. They are
    renamed to the shared ``output_name`` so both sides can be compared.
    ``thresholds`` are score cut-offs turned into Splink levels
    (``score >= threshold``).
    """

    UNIQUE_ID_COLUMN_NAME = "unique_id"
    SOURCE_DATASET_COLUMN_NAME = "source_dataset"
    def __init__(self, col_a: str, col_b: str, output_name: str, thresholds: list, **nargs):
        self.col_a = col_a
        self.col_b = col_b
        self.output_name = output_name
        self.thresholds = thresholds

    @abstractmethod
    def get_splink_configuration(self) -> List[Any]:
        """Splink configuration already using the unified name (output_name)."""
        pass

    @staticmethod
    def force_unique(df: DataFrame, col_name) -> Union[DataFrame, Optional[DataFrame]]:
        df_a_unique = df.dropDuplicates([col_name])
        return df_a_unique


    def pre_process_data(self, df_a: DataFrame, df_b: Optional[DataFrame] = None) -> Tuple[DataFrame, Optional[DataFrame]]:
        changed_a = False
        changed_b = False
        if not SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME in df_a.columns:
            df_a = df_a.withColumn(SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME, F.col("id"))
            changed_a = True
        if self.col_a in df_a.columns:
            df_a = df_a.withColumn(f"{self.output_name}", F.col(self.col_a))
            df_a = df_a.drop(self.col_a)
            changed_a = True
        if not SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME in df_a.columns:
            df_a = df_a.withColumn(SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME, F.lit(self.col_a))
            changed_a = True
        if changed_a:
            df_a = df_a.select(SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME, SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME, f"{self.output_name}")
        if df_b is not None:
            if not SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME in df_b.columns:
                df_b = df_b.withColumn(SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME, F.col("id"))
                changed_b = True
            if self.col_b in df_b.columns:
                df_b = df_b.withColumn(f"{self.output_name}", F.col(self.col_b))
                df_b = df_b.drop(self.col_b)
                changed_b = True
            if not SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME in df_b.columns:
                df_b = df_b.withColumn(SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME, F.lit(self.col_b))
                changed_b = True
            if changed_b:
                df_b = df_b.select(SimilarityAlgorithm.UNIQUE_ID_COLUMN_NAME, SimilarityAlgorithm.SOURCE_DATASET_COLUMN_NAME, f"{self.output_name}")
        return df_a, df_b

@registry_to_portada_similarity_algorithms
class LevenshteinJaroWinAlgorithm(SimilarityAlgorithm):
    """
    Weighted mix of Levenshtein similarity and Jaro-Winkler.

    Measures: orthographic closeness, blending edit distance with
    prefix-aware Jaro-Winkler. Default weights: 0.4 Levenshtein + 0.6 Jaro.
    Score in [0, 1]. Useful when both insertions/deletions and shared
    prefixes (names, toponyms) matter.
    """

    def __init__(
        self,
        col_a: str,
        col_b: str,
        output_name: str,
        thresholds: list,
        lev_weight: float = None,
        jaro_weight: float = None,
        **nargs,
    ):
        super().__init__(col_a, col_b, output_name, thresholds, **nargs)
        self._lev_weight, self._jaro_weight = self._resolve_weights(lev_weight, jaro_weight)

    @staticmethod
    def _resolve_weights(lev_weight: Optional[float], jaro_weight: Optional[float]) -> Tuple[float, float]:
        if lev_weight is None and jaro_weight is None:
            return 0.4, 0.6
        if lev_weight is None:
            jaro_weight = float(jaro_weight)
            return 1.0 - jaro_weight, jaro_weight
        if jaro_weight is None:
            lev_weight = float(lev_weight)
            return lev_weight, 1.0 - lev_weight

        lev_weight = float(lev_weight)
        jaro_weight = float(jaro_weight)
        total = lev_weight + jaro_weight
        if total <= 0:
            raise ValueError("lev_weight and jaro_weight must sum to a positive value")
        return lev_weight / total, jaro_weight / total

    def _levenshtein_similarity_sql(self) -> str:
        col = self.output_name
        return (
            f"(1.0 - (levenshtein({col}_l, {col}_r) / "
            f"cast(greatest(length({col}_l), length({col}_r), 1) as double)))"
        )

    def _weighted_score_sql(self) -> str:
        col = self.output_name
        lev_sim = self._levenshtein_similarity_sql()
        jaro_sim = f"jaro_winkler({col}_l, {col}_r)"
        return (
            f"(({self._lev_weight} * {lev_sim}) + "
            f"({self._jaro_weight} * {jaro_sim}))"
        )

    def get_splink_configuration(self) -> List[Any]:
        return [
            {
                "sql_condition": f"{self._weighted_score_sql()} >= {thr}",
                "label_for_charts": (
                    f"Weighted Levenshtein+Jaro "
                    f"({self._lev_weight:.2f}/{self._jaro_weight:.2f}) >= {thr}"
                ),
            }
            for thr in self.thresholds
        ]



@registry_to_portada_similarity_algorithms
class LevenshteinAlgorithm(SimilarityAlgorithm):
    """
    Normalized Levenshtein similarity.

    Measures: how many single-character insertions, deletions or substitutions
    are needed to turn string A into string B, then
    ``1 - distance / max(len(A), len(B))``.
    Score in [0, 1]. Sensitive to OCR noise and typos; does not know about
    pronunciation or meaning.
    """

    def get_splink_configuration(self) -> List[Any]:
        r =[{
                "sql_condition": (
                    f"1.0 - (levenshtein({self.output_name}_l, {self.output_name}_r) / "
                    f"cast(greatest(length({self.output_name}_l), length({self.output_name}_r), 1) as double)) >= {thr}"
                ),
                "label_for_charts": f"Levenshtein Similarity >= {thr}"
            } for thr in self.thresholds]
        return  r


@registry_to_portada_similarity_algorithms
class RootLevenshteinAlgorithm(SimilarityAlgorithm):
    """
    Levenshtein similarity on truncated word roots.

    Measures: the same edit similarity as ``LevenshteinAlgorithm``, but after
    dropping up to ``max_suffix_length`` trailing characters while keeping at
    least ``min_root_length``. Helps when inflected endings (gender, number)
    should not count as a full mismatch.
    """

    def __init__(
        self,
        col_a: str,
        col_b: str,
        output_name: str,
        thresholds: list,
        max_suffix_length: int,
        min_root_length: int,
        **nargs,
    ):
        super().__init__(col_a, col_b, output_name, thresholds, **nargs)
        if max_suffix_length < 0:
            raise ValueError("max_suffix_length must be >= 0")
        if min_root_length < 1:
            raise ValueError("min_root_length must be >= 1")
        self.max_suffix_length = int(max_suffix_length)
        self.min_root_length = int(min_root_length)
        self.output_derived_col = f"{output_name}_root"

    def pre_process_data(self, df_a: DataFrame, df_b: Optional[DataFrame] = None) -> Tuple[DataFrame, Optional[DataFrame]]:
        df_a, df_b = super().pre_process_data(df_a, df_b)
        root_expr = _root_column_expr(
            self.output_name, self.max_suffix_length, self.min_root_length
        )
        df_a = _enrich_with_distinct_expression(
            df_a, self.output_name, self.output_derived_col, root_expr
        )
        if df_b is not None:
            df_b = _enrich_with_distinct_expression(
                df_b, self.output_name, self.output_derived_col, root_expr
            )
        return df_a, df_b

    def get_splink_configuration(self) -> List[Any]:
        col = self.output_derived_col
        return [
            {
                "sql_condition": (
                    f"1.0 - (levenshtein({col}_l, {col}_r) / "
                    f"cast(greatest(length({col}_l), length({col}_r), 1) as double)) >= {thr}"
                ),
                "label_for_charts": f"Root Levenshtein Similarity >= {thr}",
            }
            for thr in self.thresholds
        ]


@registry_to_portada_similarity_algorithms
class JaroWinklerAlgorithm(SimilarityAlgorithm):
    """
    Jaro-Winkler string similarity.

    Measures: character overlap and transpositions (Jaro), with extra weight
    for a shared prefix (Winkler). Score in [0, 1]. Strong on short names
    and on strings that share a common beginning (e.g. ``Barcelona`` /
    ``Barcelon``).
    """

    def get_splink_configuration(self) -> List[Any]:
        # Splink Spark jar registers "jaro_winkler", not "jaro_winkler_similarity".
        r = [{"sql_condition": f"jaro_winkler({self.output_name}_l, {self.output_name}_r) >= {thr}",
             "label_for_charts": f"Jaro_Winkler Similarity >= {thr}"} for thr in self.thresholds]
        return r


@registry_to_portada_similarity_algorithms
class SoundexAlgorithm(SimilarityAlgorithm):
    """
    Phonetic similarity via Soundex codes.

    Measures: whether two strings *sound* alike under classic Soundex
    (English-oriented: keep first letter, encode consonants, drop vowels).
    The comparison then applies Levenshtein on the Soundex codes.
    Useful for surname variants; weaker on non-English orthography.
    """

    def __init__(self, col_a: str, col_b: str, output_name: str, thresholds: list, **nargs):
        super().__init__(col_a, col_b, output_name, thresholds, **nargs)
        self.output_derived_col = f"{output_name}_soundex"

    def pre_process_data(self, df_a: DataFrame, df_b: Optional[DataFrame] = None) -> Tuple[DataFrame, Optional[DataFrame]]:
        df_a, df_b = super().pre_process_data(df_a, df_b)
        df_a = _enrich_with_distinct_expression(
            df_a, self.output_name, self.output_derived_col, F.soundex(F.col(self.output_name))
        )
        if df_b is not None:
            df_b = _enrich_with_distinct_expression(
                df_b, self.output_name, self.output_derived_col, F.soundex(F.col(self.output_name))
            )
        return df_a, df_b

    def get_splink_configuration(self) -> List[Any]:
        col = self.output_derived_col
        return [
            {
                "sql_condition": (
                    f"1.0 - (levenshtein({col}_l, {col}_r) / "
                    f"cast(greatest(length({col}_l), length({col}_r), 1) as double)) >= {thr}"
                ),
                "label_for_charts": f"Soundex Similarity >= {thr}",
            }
            for thr in self.thresholds
        ]


@registry_to_portada_similarity_algorithms
class PhoneticDmAlgorithm(SimilarityAlgorithm):
    """
    Phonetic similarity via Double Metaphone.

    Measures: pronunciation using primary and secondary Double Metaphone
    codes (better than Soundex for non-English names). An exact or
    cross match of codes scores as a dedicated Splink level; otherwise
    the best Levenshtein ratio among the code pairs is used.
    """

    def __init__(self, col_a: str, col_b: str, output_name: str, thresholds: list, **nargs):
        super().__init__(col_a, col_b, output_name, thresholds, **nargs)
        self.output_derived_col_p = f"{output_name}_dm_p"
        self.output_derived_col_s = f"{output_name}_dm_s"
        self.dm_sim_udf_name = f"dm_sim_{_normalize_spark_identifier(output_name)}"

    def _add_dmetaphone_columns(
        self, df: Union[DataFrame, TracedDataFrame], text_col: str, col_p: str, col_s: str
    ) -> Union[DataFrame, TracedDataFrame]:
        @pandas_udf("string")
        def dmetaphone_primary_udf(texts: pd.Series) -> pd.Series:
            return pd.Series([_dmetaphone_codes(t)[0] for t in texts.tolist()])

        @pandas_udf("string")
        def dmetaphone_secondary_udf(texts: pd.Series) -> pd.Series:
            return pd.Series([_dmetaphone_codes(t)[1] for t in texts.tolist()])

        unique_texts_df = df.select(F.col(text_col)).distinct()
        unique_with_codes = (
            unique_texts_df.withColumn(col_p, dmetaphone_primary_udf(F.col(text_col)))
            .withColumn(col_s, dmetaphone_secondary_udf(F.col(text_col)))
        )
        return df.alias("a").join(unique_with_codes.alias("b"), on=text_col, how="left").select(
            "a.*", f"b.{col_p}", f"b.{col_s}"
        )

    def pre_process_data(self, df_a: DataFrame, df_b: Optional[DataFrame] = None) -> Tuple[DataFrame, Optional[DataFrame]]:
        df_a, df_b = super().pre_process_data(df_a, df_b)
        spark = df_a.sparkSession
        udf_name = self.dm_sim_udf_name

        @pandas_udf("double")
        def dm_sim_udf(s1: pd.Series, s2: pd.Series) -> pd.Series:
            return pd.Series([_dmetaphone_similarity(a, b) for a, b in zip(s1.tolist(), s2.tolist())])

        spark.udf.register(udf_name, dm_sim_udf)

        df_a = self._add_dmetaphone_columns(df_a, self.output_name, self.output_derived_col_p, self.output_derived_col_s)
        if df_b is not None:
            df_b = self._add_dmetaphone_columns(df_b, self.output_name, self.output_derived_col_p, self.output_derived_col_s)
        return df_a, df_b

    def get_splink_configuration(self) -> List[Any]:
        p_col = self.output_derived_col_p
        s_col = self.output_derived_col_s
        levels = [
            {
                "sql_condition": (
                    f"{p_col}_l = {p_col}_r OR {p_col}_l = {s_col}_r OR "
                    f"{s_col}_l = {p_col}_r OR {s_col}_l = {s_col}_r"
                ),
                "label_for_charts": "Double Metaphone exact/cross match",
            }
        ]
        levels.extend(
            {
                "sql_condition": f"{self.dm_sim_udf_name}({self.output_name}_l, {self.output_name}_r) >= {thr}",
                "label_for_charts": f"Double Metaphone Similarity >= {thr}",
            }
            for thr in self.thresholds
        )
        return levels


@registry_to_portada_similarity_algorithms
class NgramAlgorithm(SimilarityAlgorithm):
    """
    Character n-gram Jaccard similarity.

    Measures: overlap of sliding character n-grams (default ``n=2``, bigrams),
    padded so word boundaries also contribute. Jaccard is
    ``|intersection| / |union|`` of the two n-gram sets. Score in [0, 1].
    Robust to small OCR errors. This is character-level, so word
    reordering is not treated as a match.
    """

    def __init__(self, col_a: str, col_b: str, output_name: str, thresholds: list, n: int = 2, **nargs):
        super().__init__(col_a, col_b, output_name, thresholds, **nargs)
        self.n = n
        self.udf_name = f"ngram_jaccard_{n}_{_normalize_spark_identifier(output_name)}"

    def pre_process_data(self, df_a: DataFrame, df_b: Optional[DataFrame] = None) -> Tuple[DataFrame, Optional[DataFrame]]:
        df_a, df_b = super().pre_process_data(df_a, df_b)
        spark = df_a.sparkSession
        n = self.n
        udf_name = self.udf_name

        @pandas_udf("double")
        def ngram_jaccard_udf(s1: pd.Series, s2: pd.Series) -> pd.Series:
            return pd.Series([_ngram_jaccard(a, b, n) for a, b in zip(s1.tolist(), s2.tolist())])

        spark.udf.register(udf_name, ngram_jaccard_udf)
        return df_a, df_b

    def get_splink_configuration(self) -> List[Any]:
        return [
            {
                "sql_condition": f"{self.udf_name}({self.output_name}_l, {self.output_name}_r) >= {thr}",
                "label_for_charts": f"Ngram({self.n}) Jaccard >= {thr}",
            }
            for thr in self.thresholds
        ]


@registry_to_portada_similarity_algorithms
class TokenCoverageAlgorithm(SimilarityAlgorithm):
    """
    Word coverage of the voice by the citation.

    Measures: the share of the voice's words that appear in the citation,
    word by word with a fuzzy match (Levenshtein ratio of at least
    ``min_token_similarity``, to absorb OCR errors). Score in [0, 1].
    Asymmetric on purpose: extra words in the citation (qualifiers such as
    ``goleta joven``) do not lower the score, while voice words missing from
    the citation do (``goleta`` vs ``bergantin goleta`` scores 0.5).
    Words in ``stopwords`` are ignored unless a text has nothing else.

    Compares a derived column ``{output_name}_tokens`` (the text as
    lower-case, accent-free words joined by spaces), so it is a Splink
    comparison of its own, independent of the order of the other algorithms
    on ``output_name``.

    Assumes the citation is the left (``_l``) side and the voice the right
    (``_r``) side of the Splink comparison, as in ``PortadaLinkerWithSplink``.
    """

    def __init__(
        self,
        col_a: str,
        col_b: str,
        output_name: str,
        thresholds: list,
        min_token_similarity: float = 0.8,
        stopwords: Optional[List[str]] = None,
        **nargs,
    ):
        super().__init__(col_a, col_b, output_name, thresholds, **nargs)
        if not 0.0 < float(min_token_similarity) <= 1.0:
            raise ValueError("min_token_similarity must be in (0, 1]")
        self.min_token_similarity = float(min_token_similarity)
        self.stopwords = frozenset(
            DEFAULT_TOKEN_STOPWORDS if stopwords is None else (w.lower() for w in stopwords)
        )
        self.udf_name = f"token_coverage_{_normalize_spark_identifier(output_name)}"
        self.output_derived_col = f"{output_name}_tokens"

    def score(self, citation: Optional[str], voice: Optional[str]) -> float:
        return _token_coverage(citation, voice, self.min_token_similarity, self.stopwords)

    def pre_process_data(self, df_a: DataFrame, df_b: Optional[DataFrame] = None) -> Tuple[DataFrame, Optional[DataFrame]]:
        df_a, df_b = super().pre_process_data(df_a, df_b)
        spark = df_a.sparkSession
        min_token_similarity = self.min_token_similarity
        stopwords = self.stopwords

        @pandas_udf("double")
        def token_coverage_udf(citations: pd.Series, voices: pd.Series) -> pd.Series:
            return pd.Series(
                [
                    _token_coverage(c, v, min_token_similarity, stopwords)
                    for c, v in zip(citations.tolist(), voices.tolist())
                ]
            )

        @pandas_udf("string")
        def tokens_udf(texts: pd.Series) -> pd.Series:
            return pd.Series(
                [" ".join(_text_tokens(t)) or None for t in texts.tolist()]
            )

        spark.udf.register(self.udf_name, token_coverage_udf)
        tokens_expr = tokens_udf(F.col(self.output_name))
        df_a = _enrich_with_distinct_expression(
            df_a, self.output_name, self.output_derived_col, tokens_expr
        )
        if df_b is not None:
            df_b = _enrich_with_distinct_expression(
                df_b, self.output_name, self.output_derived_col, tokens_expr
            )
        return df_a, df_b

    def get_splink_configuration(self) -> List[Any]:
        col = self.output_derived_col
        return [
            {
                "sql_condition": f"{self.udf_name}({col}_l, {col}_r) >= {thr}",
                "label_for_charts": f"Token coverage >= {thr}",
            }
            for thr in self.thresholds
        ]


class AbstractEmbeddingModelAlgorithm(SimilarityAlgorithm):
    """
    Base class for neural / embedding similarity.

    Each string is encoded into a dense vector; the pair is scored with
    cosine similarity. Unlike edit or phonetic metrics, this can match
    strings that *mean* the same thing even if spelling differs.
    Subclasses differ only in the embedding model they load.
    """

    def __init__(self, col_a: str, col_b: str, output_name: str, thresholds: list, model_name: str, **nargs):
        super().__init__(col_a, col_b, output_name, thresholds, **nargs)
        self.model_name = model_name
        self.output_vector_col = None

    def pre_process_data(self, df_a: DataFrame, df_b: Optional[DataFrame] = None) -> Tuple[DataFrame, Optional[DataFrame]]:
        df_a, df_b = super().pre_process_data(df_a, df_b)
        spark = df_a.sparkSession

        # Register the UDF using the unified name that Splink SQL will request
        @pandas_udf("double")
        def cosine_similarity_udf(v1: pd.Series, v2: pd.Series) -> pd.Series:
            def cos_dist(x, y):
                if x is None or y is None: return 0.0
                ax, ay = np.array(x), np.array(y)
                norm_x, norm_y = np.linalg.norm(ax), np.linalg.norm(ay)
                return float(np.dot(ax, ay) / (norm_x * norm_y)) if norm_x and norm_y else 0.0

            return pd.Series([cos_dist(i, j) for i, j in zip(v1, v2)])

        spark.udf.register(f"cos_sim_{self.output_vector_col}", cosine_similarity_udf)

        # 2. CALCULATE THE REAL VECTORS FOR EACH DATAFRAME AND COLUMN
        print(f">> Generant embeddings reals amb el model: {self.model_name}")
        df_a_enriched = self._compute_embeddings_distributed(df_a, self.output_name, self.output_vector_col)

        df_b_enriched = None
        if df_b is not None:
            df_b_enriched = self._compute_embeddings_distributed(df_b, self.output_name, self.output_vector_col)

        return df_a_enriched, df_b_enriched

    @abstractmethod
    def _compute_embeddings_distributed(self, df: Union[DataFrame, TracedDataFrame], text_col: str, vector_col: str) -> Union[DataFrame, TracedDataFrame]:
        pass

    @staticmethod
    def normalize_spark_name(name: str) -> str:
        return _normalize_spark_identifier(name)

@registry_to_portada_similarity_algorithms
class SentenceModelAlgorithm(AbstractEmbeddingModelAlgorithm):
    """
    Semantic similarity with a text2vec SentenceModel.

    Measures: cosine similarity of multilingual sentence embeddings
    (default ``shibing624/text2vec-base-multilingual``). Captures meaning
    of short texts (names, places, snippets), not character edits.
    """

    def __init__(self, col_a: str, col_b: str, output_name: str, thresholds: list, model_name = "shibing624/text2vec-base-multilingual", **nargs):
        super().__init__(col_a=col_a, col_b=col_b, output_name=output_name, thresholds=thresholds,  model_name= model_name, **nargs)
        # Vector column names during preprocessing
        mn = AbstractEmbeddingModelAlgorithm.normalize_spark_name(model_name)
        self.output_vector_col = f"{output_name}_sm_{mn}"


    def _compute_embeddings_distributed(self, df: Union[DataFrame, TracedDataFrame], text_col: str, vector_col: str) -> Union[DataFrame, TracedDataFrame]:
        # We capture the model name in a local variable so that it is available in Spark closure
        model_name = self.model_name

        # We define a Pandas UDF based on Iterators for maximum performance in Spark
        @pandas_udf("array<double>")
        def get_embeddings_udf(iterator: Iterator[pd.Series]) -> Iterator[pd.Series]:
            # --- THIS IS EXECUTED WITHIN SPARK WORKERS ---
            # We load the HuggingFace/SentenceTransformers model HERE.
            # Since it is outside the 'for' loop, it will only be loaded ONCE per Spark partition.
            from text2vec import SentenceModel
            model = SentenceModel(model_name)

            for text_batch in iterator:
                # Replace nulls with empty strings to avoid tokenizer errors
                texts = text_batch.fillna("").tolist()

                # We generate the vectors in blocks (thanks to PyTorch/Numpy it is done in parallel)
                embeddings = model.encode(texts, show_progress_bar=False)

                # Convert the numpy array to a series of ordinary Python lists
                # this way Spark can map it correctly to the "array<double>" type
                yield pd.Series(embeddings.tolist())

        # We apply the UDF generating the actual vector column
        # We apply the unique JOIN logic
        unique_texts_df = df.select(F.col(text_col)).distinct()
        # noinspection PyTypeChecker
        unique_vectors_df = unique_texts_df.withColumn(vector_col, get_embeddings_udf(F.col(text_col)))

        return df.alias("a").join(unique_vectors_df.alias("b"), on=text_col, how="left").select("a.*",  f"b.{vector_col}")


    def get_splink_configuration(self) -> List[Any]:
        udf_name = f"cos_sim_{self.output_vector_col}"
        r = [{"sql_condition": f"{udf_name}({self.output_vector_col}_l, {self.output_vector_col}_r) >= {thr}", "label_for_charts": f"SentenceModel({self.model_name}): semantic match >= {thr}"} for thr in self.thresholds]
        return r


@registry_to_portada_similarity_algorithms
class FastTextAlgorithm(AbstractEmbeddingModelAlgorithm):
    """
    Semantic similarity with a FastText model.

    Measures: cosine similarity of FastText sentence vectors loaded from
    ``model_path``. Subword n-grams make it resilient to rare words and
    light spelling variation while still encoding meaning.
    """

    def __init__(
        self,
        col_a: str,
        col_b: str,
        output_name: str,
        thresholds: list,
        model_path: str,
        **nargs,
    ):
        super().__init__(
            col_a=col_a,
            col_b=col_b,
            output_name=output_name,
            thresholds=thresholds,
            model_name=model_path,
            **nargs,
        )
        self.model_path = model_path
        mn = AbstractEmbeddingModelAlgorithm.normalize_spark_name(os.path.basename(model_path))
        self.output_vector_col = f"{output_name}_ft_{mn}"

    def _compute_embeddings_distributed(
        self, df: Union[DataFrame, TracedDataFrame], text_col: str, vector_col: str
    ) -> Union[DataFrame, TracedDataFrame]:
        model_path = self.model_path

        @pandas_udf("array<double>")
        def get_fasttext_embeddings_udf(iterator: Iterator[pd.Series]) -> Iterator[pd.Series]:
            import fasttext

            model = fasttext.load_model(model_path)
            for text_batch in iterator:
                texts = text_batch.fillna("").tolist()
                embeddings = [model.get_sentence_vector(text).tolist() for text in texts]
                yield pd.Series(embeddings)

        unique_texts_df = df.select(F.col(text_col)).distinct()
        unique_vectors_df = unique_texts_df.withColumn(
            vector_col, get_fasttext_embeddings_udf(F.col(text_col))
        )
        return df.alias("a").join(unique_vectors_df.alias("b"), on=text_col, how="left").select(
            "a.*", f"b.{vector_col}"
        )

    def get_splink_configuration(self) -> List[Any]:
        udf_name = f"cos_sim_{self.output_vector_col}"
        return [
            {
                "sql_condition": (
                    f"{udf_name}({self.output_vector_col}_l, {self.output_vector_col}_r) >= {thr}"
                ),
                "label_for_charts": f"FastText({self.model_path}): semantic match >= {thr}",
            }
            for thr in self.thresholds
        ]


@registry_to_portada_similarity_algorithms
class SentenceTransformerAlgorithm(AbstractEmbeddingModelAlgorithm):
    """
    Semantic similarity with a SentenceTransformer model.

    Measures: cosine similarity of dense embeddings
    (default ``paraphrase-multilingual-mpnet-base-v2``). Strong paraphrase
    and multilingual matching; heavier than character metrics.
    """

    def __init__(self, col_a: str, col_b: str, output_name: str, thresholds: list, model_name="paraphrase-multilingual-mpnet-base-v2", **nargs):
        super().__init__(col_a=col_a, col_b=col_b, output_name=output_name, thresholds=thresholds,  model_name=model_name, **nargs)
        # Vector column names during preprocessing
        mn = AbstractEmbeddingModelAlgorithm.normalize_spark_name(model_name)
        self.output_vector_col = f"{output_name}_st_{mn}"


    def _compute_embeddings_distributed(self, df: DataFrame, text_col: str, vector_col: str) -> DataFrame:
        # We capture the model name in a local variable so that it is available in Spark closure
        model_name = self.model_name

        # We define a Pandas UDF based on Iterators for maximum performance in Spark
        @pandas_udf("array<double>")
        def get_embeddings_udf(iterator: Iterator[pd.Series]) -> Iterator[pd.Series]:
            # --- THIS IS EXECUTED WITHIN SPARK WORKERS ---
            # We load the HuggingFace/SentenceTransformers model HERE.
            # Since it is outside the 'for' loop, it will only be loaded ONCE per Spark partition.
            from sentence_transformers import SentenceTransformer
            model = SentenceTransformer(model_name)

            for text_batch in iterator:
                # Replace nulls with empty strings to avoid tokenizer errors
                texts = text_batch.fillna("").tolist()

                # We generate the vectors in blocks (thanks to PyTorch/Numpy it is done in parallel)
                embeddings = model.encode(texts, show_progress_bar=False)

                # Convert the numpy array to a series of ordinary Python lists
                # this way Spark can map it correctly to the "array<double>" type
                yield pd.Series(embeddings.tolist())

        # We apply the UDF generating the actual vector column
        # We apply the unique JOIN logic
        unique_texts_df = df.select(F.col(text_col)).distinct()
        # noinspection PyTypeChecker
        unique_vectors_df = unique_texts_df.withColumn(vector_col, get_embeddings_udf(F.col(text_col)))

        return df.alias("a").join(unique_vectors_df.alias("b"), on=text_col, how="left").select("a.*", f"b.{vector_col}")

    def get_splink_configuration(self) -> List[Any]:
        udf_name = f"cos_sim_{self.output_vector_col}"
        r = [{"sql_condition": f"{udf_name}({self.output_vector_col}_l, {self.output_vector_col}_r) >= {thr}",
             "label_for_charts": f"SentenceTransformer({self.model_name}): semantic match >= {thr}"} for thr in self.thresholds]
        return r

@registry_to_portada_similarity_algorithms
class ByT5Algorithm(AbstractEmbeddingModelAlgorithm):
    """
    Semantic similarity with a ByT5 encoder.

    Measures: cosine similarity of L2-normalized, attention-masked mean
    pooled ByT5 hidden states (default ``google/byt5-small``). Byte-level
    tokenization is robust to noisy OCR text and unseen characters.
    """

    def __init__(
        self,
        col_a: str,
        col_b: str,
        output_name: str,
        thresholds: list,
        model_name: str = "google/byt5-small",
        batch_size: int = 16,
        max_length: int = 128,
        **nargs,
    ):
        super().__init__(col_a, col_b, output_name, thresholds=thresholds, model_name=model_name, **nargs)
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if max_length < 1:
            raise ValueError("max_length must be >= 1")
        self.batch_size = int(batch_size)
        self.max_length = int(max_length)
        self.device = "cuda" if torch.cuda.is_available() else "cpu"
        # Vector column names during preprocessing
        mn = AbstractEmbeddingModelAlgorithm.normalize_spark_name(model_name)
        self.output_vector_col = f"{output_name}_byt5_vector_{mn}"

    def _compute_embeddings_distributed(self, df: DataFrame, text_col: str, vector_col: str) -> DataFrame:
        # Extract configuration to local variables to serialize only what is necessary
        model_name = self.model_name
        batch_size = self.batch_size
        max_length = self.max_length

        @pandas_udf("array<double>")
        def get_byt5_embeddings_udf(iterator: Iterator[pd.Series]) -> Iterator[pd.Series]:
            # Resolve device in the worker: Spark UDFs may not inherit driver CUDA state.
            device = "cuda" if torch.cuda.is_available() else "cpu"
            from transformers import AutoTokenizer, T5EncoderModel

            # Only one Spark worker may keep ByT5 on the GPU at a time.
            with _exclusive_cuda_lock(device == "cuda"):
                tokenizer = AutoTokenizer.from_pretrained(model_name)
                model = T5EncoderModel.from_pretrained(model_name).to(device)
                model.eval()
                try:
                    for text_batch in iterator:
                        texts = text_batch.fillna("").tolist()
                        vecs = _byt5_embed_texts(
                            texts,
                            tokenizer,
                            model,
                            device,
                            batch_size,
                            max_length,
                        )
                        yield pd.Series(vecs)
                finally:
                    del model
                    if device == "cuda" and torch.cuda.is_available():
                        torch.cuda.empty_cache()

        # We apply the unique JOIN logic
        unique_texts_df = df.select(F.col(text_col)).distinct()
        # noinspection PyTypeChecker
        unique_vectors_df = unique_texts_df.withColumn(vector_col, get_byt5_embeddings_udf(F.col(text_col)))

        return df.alias("a").join(unique_vectors_df.alias("b"), on=text_col, how="left").select("a.*", f"b.{vector_col}")

    def get_splink_configuration(self) -> List[Any]:
        udf_name = f"cos_sim_{self.output_vector_col}"
        r = [{"sql_condition": f"{udf_name}({self.output_vector_col}_l, {self.output_vector_col}_r) >= {thr}",
                 "label_for_charts": f"ByT5({self.model_name}): Semantic Match >= {thr}"} for thr in self.thresholds]
        return r
