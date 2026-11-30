"""
Comprehensive Evaluation of all 6 Benchmark Models with Sequential All-In Constraints.
Saves updated JSON metrics in `reports/benchmarks/` and full hourly equity curves.
"""

import os
os.environ['TF_CPP_MIN_LOG_LEVEL'] = '2'
os.environ['OMP_NUM_THREADS'] = '12'
os.environ['TF_NUM_INTRAOP_THREADS'] = '12'
os.environ['TF_NUM_INTEROP_THREADS'] = '2'

import sys
import json
import joblib
import numpy as np
import pandas as pd
import xgboost as xgb
import tensorflow as tf
from sklearn.metrics import accuracy_score, roc_auc_score

# Add benchmark directory
BENCH_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.append(BENCH_DIR)
from benchmark_evaluator import load_benchmark_data, create_sequences, run_sequential_backtest, evaluate_and_save_model, BENCHMARK_RESULTS_DIR

MODELS_DIR = os.path.abspath(os.path.join(BENCH_DIR, '..', '..', '..', 'models', 'benchmarks'))

# Custom layers for BLSTM and TFT
class TemporalAttention(tf.keras.layers.Layer):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
    def build(self, input_shape):
        self.W = self.add_weight(shape=(input_shape[-1], 1), initializer='glorot_uniform', trainable=True)
        self.b = self.add_weight(shape=(1,), initializer='zeros', trainable=True)
        super().build(input_shape)
    def call(self, x):
        e = tf.tanh(tf.matmul(x, self.W) + self.b)
        a = tf.nn.softmax(e, axis=1)
        return tf.reduce_sum(x * a, axis=1)

class GLU(tf.keras.layers.Layer):
    def __init__(self, units, **kwargs):
        super().__init__(**kwargs)
        self.units = units
        self.dense = tf.keras.layers.Dense(units * 2)
    def call(self, inputs):
        projected = self.dense(inputs)
        return projected[..., :self.units] * tf.sigmoid(projected[..., self.units:])

class GRN(tf.keras.layers.Layer):
    def __init__(self, units, dropout_rate=0.1, **kwargs):
        super().__init__(**kwargs)
        self.units = units
        self.dense1 = tf.keras.layers.Dense(units, activation='elu')
        self.dense2 = tf.keras.layers.Dense(units)
        self.dropout = tf.keras.layers.Dropout(dropout_rate)
        self.glu = GLU(units)
        self.ln = tf.keras.layers.LayerNormalization()
        self.res_proj = tf.keras.layers.Dense(units)
    def call(self, inputs):
        x = self.dense1(inputs)
        x = self.dense2(x)
        x = self.dropout(x)
        x = self.glu(x)
        res = self.res_proj(inputs)
        return self.ln(x + res)

class VariableSelectionNetwork(tf.keras.layers.Layer):
    def __init__(self, num_features, units, dropout_rate=0.1, **kwargs):
        super().__init__(**kwargs)
        self.num_features = num_features
        self.units = units
        self.grn_weights = GRN(num_features, dropout_rate)
        self.feature_proj = tf.keras.layers.Dense(units)
        self.post_grn = GRN(units, dropout_rate)
        self.softmax = tf.keras.layers.Softmax(axis=-1)
    def call(self, inputs):
        weights = self.softmax(self.grn_weights(inputs))
        expanded_weights = tf.expand_dims(weights, -1)
        feat_expanded = tf.expand_dims(inputs, -1)
        weighted_features = feat_expanded * expanded_weights
        projected = self.feature_proj(weighted_features)
        summed = tf.reduce_sum(projected, axis=-2)
        return self.post_grn(summed)


def run_all():
    print("=" * 80)
    print(" URUCHAMIANIE REALISTYCZNEJ EWALUACJI ALL-IN DLA WSZYSTKICH 6 MODELI")
    print("=" * 80)
    
    data = load_benchmark_data(num_features=36)
    test_df = data['test_df'].reset_index(drop=True)
    X_test = data['X_test']
    y_test = data['y_test']
    
    print(f"Liczba próbek testowych: {len(test_df)} godzin")
    
    # Storage for equity curves
    equity_dict = {
        'timestamp': test_df['timestamp'].values if 'timestamp' in test_df.columns else np.arange(len(test_df)),
        'btc_price': test_df['Close'].values
    }
    
    # 1. Buy & Hold Benchmark
    p0 = test_df['Close'].values[0]
    equity_dict['Buy_Hold_BTC'] = 10000.0 * (test_df['Close'].values / p0)
    
    # 2. Baseline Model (Point classifier Close[t+24] > Close[t])
    # Naive baseline trading: enter when 24h momentum > 0 or random walk
    baseline_prob = (test_df['Close'] > test_df['Close'].shift(24)).astype(float).fillna(0.5).values
    _, res_baseline = evaluate_and_save_model(
        model_name="Baseline_Point",
        y_true=y_test,
        y_prob=baseline_prob,
        test_df=test_df,
        window_offset=0,
        details={"type": "Naive 24h momentum baseline"}
    )
    equity_dict['Baseline_Point'] = res_baseline['equity_curve']
    
    # 3. XGBoost Champion
    print("\n[1/6] Ewaluacja XGBoost...")
    xgb_clf = xgb.XGBClassifier()
    xgb_clf.load_model(os.path.join(MODELS_DIR, 'xgboost_champion.json'))
    p_xgb = xgb_clf.predict_proba(X_test)[:, 1]
    _, res_xgb = evaluate_and_save_model(
        model_name="XGBoost",
        y_true=y_test,
        y_prob=p_xgb,
        test_df=test_df,
        window_offset=0,
        details={"num_features": 36, "model_type": "Gradient Boosted Trees"}
    )
    equity_dict['XGBoost'] = res_xgb['equity_curve']
    
    # 4. SVM Champion (RBF Nystroem)
    print("\n[2/6] Ewaluacja SVM...")
    svm_b = joblib.load(os.path.join(MODELS_DIR, 'svm_champion.joblib'))
    p_svm = svm_b['calibrated_model'].predict_proba(svm_b['nystroem'].transform(X_test[:, :24]))[:, 1]
    _, res_svm = evaluate_and_save_model(
        model_name="SVM",
        y_true=y_test,
        y_prob=p_svm,
        test_df=test_df,
        window_offset=0,
        details={"num_features": 24, "model_type": "LinearSVC + RBF Nystroem"}
    )
    equity_dict['SVM'] = res_svm['equity_curve']
    
    # 5. SARIMAX Champion
    print("\n[3/6] Ewaluacja SARIMAX...")
    sar_b = joblib.load(os.path.join(MODELS_DIR, 'sarimax_champion.joblib'))
    te_fore = sar_b['results'].get_forecast(steps=len(test_df), exog=X_test[:, sar_b['exog_idx']])
    p_sar = sar_b['calibrator'].predict_proba(sar_b['mu_scaler'].transform(te_fore.predicted_mean.reshape(-1,1)))[:, 1]
    _, res_sar = evaluate_and_save_model(
        model_name="SARIMAX",
        y_true=y_test,
        y_prob=p_sar,
        test_df=test_df,
        window_offset=0,
        details={"order": [2, 0, 2], "exog": sar_b['exog_features']}
    )
    equity_dict['SARIMAX'] = res_sar['equity_curve']
    
    # 6. Unidirectional LSTM Champion (W=48)
    print("\n[4/6] Ewaluacja LSTM (W=48)...")
    lstm_m = tf.keras.models.load_model(os.path.join(MODELS_DIR, 'lstm_champion.keras'))
    X_te_48, y_te_48 = create_sequences(X_test[:, :24], y_test, window=48)
    p_lstm = lstm_m.predict(X_te_48, verbose=0).flatten()
    _, res_lstm = evaluate_and_save_model(
        model_name="LSTM",
        y_true=y_te_48,
        y_prob=p_lstm,
        test_df=test_df,
        window_offset=47,
        details={"window": 48, "num_features": 24, "architecture": "Unidirectional LSTM + Residual Skip"}
    )
    # Pad first 47 hours with initial capital for alignment
    eq_lstm_full = np.pad(res_lstm['equity_curve'], (47, 0), mode='edge')
    equity_dict['LSTM'] = eq_lstm_full[:len(test_df)]
    
    # 7. BLSTM Champion (Conv1D + Temporal Attention, W=24)
    print("\n[5/6] Ewaluacja BLSTM Champion (W=24)...")
    blstm_m = tf.keras.models.load_model(
        os.path.join(MODELS_DIR, 'blstm_champion.keras'),
        custom_objects={'TemporalAttention': TemporalAttention}
    )
    X_te_24, y_te_24 = create_sequences(X_test[:, :24], y_test, window=24)
    p_blstm = blstm_m.predict(X_te_24, verbose=0).flatten()
    _, res_blstm = evaluate_and_save_model(
        model_name="BLSTM",
        y_true=y_te_24,
        y_prob=p_blstm,
        test_df=test_df,
        window_offset=23,
        details={"window": 24, "num_features": 24, "architecture": "Conv1D (32) + BLSTM (64) + Temporal Attention"}
    )
    eq_blstm_full = np.pad(res_blstm['equity_curve'], (23, 0), mode='edge')
    equity_dict['BLSTM'] = eq_blstm_full[:len(test_df)]
    
    # 8. TFT Champion (W=24)
    print("\n[6/6] Ewaluacja TFT (W=24)...")
    tft_m = tf.keras.models.load_model(
        os.path.join(MODELS_DIR, 'tft_champion.keras'),
        custom_objects={'GLU': GLU, 'GRN': GRN, 'VariableSelectionNetwork': VariableSelectionNetwork}
    )
    p_tft = tft_m.predict(X_te_24, verbose=0).flatten()
    _, res_tft = evaluate_and_save_model(
        model_name="TFT",
        y_true=y_te_24,
        y_prob=p_tft,
        test_df=test_df,
        window_offset=23,
        details={"window": 24, "num_features": 24, "architecture": "Temporal Fusion Transformer (VSN + GRN + MHA)"}
    )
    eq_tft_full = np.pad(res_tft['equity_curve'], (23, 0), mode='edge')
    equity_dict['TFT'] = eq_tft_full[:len(test_df)]
    
    # Save all equity curves to CSV
    eq_df = pd.DataFrame(equity_dict)
    eq_csv_path = os.path.join(BENCHMARK_RESULTS_DIR, "all_models_equity_curves.csv")
    eq_df.to_csv(eq_csv_path, index=False)
    print(f"\nZapisano pełne krzywe kapitału do: {eq_csv_path}")
    print("Wszystkie modele zostały pomyślnie i rzetelnie przetestowane!")

if __name__ == '__main__':
    run_all()
