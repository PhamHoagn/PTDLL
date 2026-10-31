"""Serializable probability-calibration helper shared by training and inference."""
from __future__ import annotations

import numpy as np
from sklearn.linear_model import LogisticRegression


class SigmoidProbabilityCalibrator:
    """Platt-style probability calibration fitted on a disjoint time block."""

    def __init__(self) -> None:
        self.model = LogisticRegression(C=1e4, solver="lbfgs", max_iter=1000)

    @staticmethod
    def _logit(probabilities: np.ndarray) -> np.ndarray:
        clipped = np.clip(np.asarray(probabilities, dtype=float), 1e-6, 1 - 1e-6)
        return np.log(clipped / (1 - clipped)).reshape(-1, 1)

    def fit(self, probabilities: np.ndarray, labels: np.ndarray) -> "SigmoidProbabilityCalibrator":
        if np.unique(labels).size != 2:
            raise ValueError("calibration_block_requires_both_classes")
        self.model.fit(self._logit(probabilities), labels)
        return self

    def predict(self, probabilities: np.ndarray) -> np.ndarray:
        return self.model.predict_proba(self._logit(probabilities))[:, 1]
