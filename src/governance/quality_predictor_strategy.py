from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from sklearn.ensemble import IsolationForest

from src.governance.ml_service import MLService


class BaseQualityPredictorStrategy(ABC):
    """Interface Strategy para preditores de qualidade de dados de múltiplas bases."""

    @property
    @abstractmethod
    def dataset_name(self) -> str:
        """Identificador lógico da base de dados."""

    @property
    @abstractmethod
    def feature_columns(self) -> List[str]:
        """Lista de colunas de métricas utilizadas pelo preditor."""

    @abstractmethod
    def train(self, historical_metrics_df: Any) -> None:
        """Treina o modelo sobre métricas históricas."""

    @abstractmethod
    def predict_anomalies(self, current_metrics_df: Any) -> Any:
        """Aplica o modelo sobre métricas atuais e retorna o resultado anotado."""


class IsolationForestQualityStrategy(BaseQualityPredictorStrategy):
    """Estratégia baseada em Isolation Forest (scikit-learn / pandas)."""

    def __init__(
        self,
        dataset_key: str,
        features: List[str],
        contamination: float = 0.05,
        random_state: int = 42,
        prediction_col: Optional[str] = None,
        score_col: str = "anomaly_score",
    ):
        self._dataset_name = dataset_key
        self._feature_columns = list(features)
        self.contamination = contamination
        self.random_state = random_state
        self.prediction_col = prediction_col or f"{dataset_key}_quality_anomaly"
        self.score_col = score_col
        self.model = IsolationForest(
            contamination=self.contamination,
            random_state=self.random_state,
        )

    @property
    def dataset_name(self) -> str:
        return self._dataset_name

    @property
    def feature_columns(self) -> List[str]:
        return self._feature_columns

    def train(self, historical_metrics_df: pd.DataFrame) -> None:
        X = historical_metrics_df[self._feature_columns].dropna()
        if X.empty:
            raise ValueError(
                f"[{self._dataset_name}] Sem dados válidos para treino nas colunas: {self._feature_columns}"
            )
        self.model.fit(X)

    def predict_anomalies(self, current_metrics_df: pd.DataFrame) -> pd.DataFrame:
        result_df = current_metrics_df.copy()
        X = result_df[self._feature_columns].fillna(0)
        result_df[self.prediction_col] = self.model.predict(X)
        result_df[self.score_col] = self.model.decision_function(X)
        return result_df


class SparkMLServiceAnomalyStrategy(BaseQualityPredictorStrategy):
    """Estratégia que delega detecção multivariada ao MLService (PySpark MLlib)."""

    def __init__(
        self,
        spark: SparkSession,
        dataset_key: str,
        features: List[str],
        k: int = 3,
        iqr_multiplier: float = 1.5,
        ml_service: Optional[MLService] = None,
    ):
        self.spark = spark
        self._dataset_name = dataset_key
        self._feature_columns = list(features)
        self.k = k
        self.iqr_multiplier = iqr_multiplier
        self.ml_service = ml_service or MLService(spark)
        self._is_fitted = False

    @property
    def dataset_name(self) -> str:
        return self._dataset_name

    @property
    def feature_columns(self) -> List[str]:
        return self._feature_columns

    def train(self, historical_metrics_df: DataFrame) -> None:
        _ = self.ml_service.detect_anomalies_kmeans(
            df=historical_metrics_df,
            feature_cols=self._feature_columns,
            k=self.k,
            model_id=f"{self._dataset_name}_kmeans_strategy",
            iqr_multiplier=self.iqr_multiplier,
        )
        self._is_fitted = True

    def predict_anomalies(self, current_metrics_df: DataFrame) -> DataFrame:
        if not self._is_fitted:
            raise RuntimeError(
                f"[{self._dataset_name}] Estratégia SparkMLServiceAnomalyStrategy precisa ser treinada antes da predição."
            )
        return self.ml_service.detect_anomalies_kmeans(
            df=current_metrics_df,
            feature_cols=self._feature_columns,
            k=self.k,
            model_id=f"{self._dataset_name}_kmeans_strategy",
            iqr_multiplier=self.iqr_multiplier,
        )


class CnpjQualityPredictor(IsolationForestQualityStrategy):
    """Estratégia concreta para a base oficial de Estabelecimentos do CNPJ (RFB)."""

    DEFAULT_FEATURES = [
        "row_count",
        "null_cnpj_basico_rate",
        "null_situacao_cadastral_rate",
        "invalid_format_rate",
        "duplicate_establishment_count",
    ]

    def __init__(
        self,
        contamination: float = 0.05,
        random_state: int = 42,
        feature_columns: Optional[List[str]] = None,
    ):
        super().__init__(
            dataset_key="cnpj_estabelecimentos",
            features=feature_columns or self.DEFAULT_FEATURES,
            contamination=contamination,
            random_state=random_state,
            prediction_col="cnpj_quality_anomaly",
            score_col="anomaly_score",
        )


class QualityPredictorContext:
    """Contexto / Registry para gerenciar estratégias de múltiplas bases e integrar ao MLService."""

    def __init__(
        self,
        strategy: BaseQualityPredictorStrategy,
        spark: Optional[SparkSession] = None,
        ml_service: Optional[MLService] = None,
    ):
        self.spark = spark
        self.ml_service = ml_service or (MLService(spark) if spark is not None else None)
        self._strategies: Dict[str, BaseQualityPredictorStrategy] = {}
        self.register_strategy(strategy)
        self.active_strategy: BaseQualityPredictorStrategy = strategy

    def register_strategy(self, strategy: BaseQualityPredictorStrategy) -> None:
        self._strategies[strategy.dataset_name] = strategy

    def use_strategy(self, dataset_name: str) -> BaseQualityPredictorStrategy:
        if dataset_name not in self._strategies:
            raise KeyError(
                f"Estratégia '{dataset_name}' não registrada. Disponíveis: {list(self._strategies.keys())}"
            )
        self.active_strategy = self._strategies[dataset_name]
        return self.active_strategy

    def train(self, historical_metrics_df: Any, dataset_name: Optional[str] = None) -> None:
        strategy = self.use_strategy(dataset_name) if dataset_name else self.active_strategy
        strategy.train(historical_metrics_df)

    def predict_anomalies(self, current_metrics_df: Any, dataset_name: Optional[str] = None) -> Any:
        strategy = self.use_strategy(dataset_name) if dataset_name else self.active_strategy
        return strategy.predict_anomalies(current_metrics_df)

    def evaluate_drift_with_ml_service(
        self,
        df_current: DataFrame,
        df_baseline: DataFrame,
        column: str,
        bins: int = 10,
    ) -> float:
        if self.ml_service is None:
            raise RuntimeError("MLService não inicializado: informe 'spark' ou 'ml_service'.")
        return self.ml_service.calculate_psi(
            df_current=df_current,
            df_baseline=df_baseline,
            column=column,
            bins=bins,
        )