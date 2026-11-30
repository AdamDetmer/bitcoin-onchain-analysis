import os
import sys
import json
import numpy as np
import pandas as pd
import joblib
import xgboost as xgb
import tensorflow as tf
from sklearn.metrics import accuracy_score, roc_auc_score

sys.path.append(r"c:\Users\bartl\OneDrive\Pulpit\magisterka\src\hourly\benchmarks")
from benchmark_evaluator import load_benchmark_data, create_sequences

MODELS_DIR = r"c:\Users\bartl\OneDrive\Pulpit\magisterka\models\benchmarks"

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

def simulate_sequential(y_prob, test_slice, tau, fee=0.0005, target_pct=0.015, horizon=24, initial=10000.0):
    n = len(y_prob)
    close_prices = test_slice['Close'].values
    high_prices = test_slice['High'].values
    
    capital = initial
    equity = np.full(n, initial, dtype=float)
    
    in_pos = False
    entry_idx = None
    entry_price = None
    tp_price = None
    btc_amount = 0.0
    trades = []
    
    for t in range(n):
        if in_pos:
            if high_prices[t] >= tp_price:
                exit_price = tp_price
                net_ret = (1.0 + target_pct) * ((1.0 - fee) ** 2) - 1.0
                capital = capital * (1.0 + net_ret)
                equity[t] = capital
                trades.append({
                    'entry_idx': entry_idx,
                    'exit_idx': t,
                    'duration': t - entry_idx,
                    'entry_price': entry_price,
                    'exit_price': exit_price,
                    'ret': net_ret,
                    'is_win': True,
                    'exit_type': 'TP'
                })
                in_pos = False
                entry_idx = None
                continue
            elif (t - entry_idx) >= horizon:
                exit_price = close_prices[t]
                net_ret = (exit_price / entry_price) * ((1.0 - fee) ** 2) - 1.0
                capital = capital * (1.0 + net_ret)
                equity[t] = capital
                trades.append({
                    'entry_idx': entry_idx,
                    'exit_idx': t,
                    'duration': t - entry_idx,
                    'entry_price': entry_price,
                    'exit_price': exit_price,
                    'ret': net_ret,
                    'is_win': (net_ret > 0),
                    'exit_type': 'TIME'
                })
                in_pos = False
                entry_idx = None
                continue
            else:
                equity[t] = btc_amount * close_prices[t] * (1.0 - fee)
                continue
                
        if not in_pos:
            equity[t] = capital
            if y_prob[t] >= tau and (t < n - 1):
                in_pos = True
                entry_idx = t
                entry_price = close_prices[t]
                tp_price = entry_price * (1.0 + target_pct)
                btc_amount = (capital * (1.0 - fee)) / entry_price
                
    if in_pos:
        t = n - 1
        exit_price = close_prices[t]
        net_ret = (exit_price / entry_price) * ((1.0 - fee) ** 2) - 1.0
        capital = capital * (1.0 + net_ret)
        equity[t] = capital
        trades.append({
            'entry_idx': entry_idx,
            'exit_idx': t,
            'duration': t - entry_idx,
            'entry_price': entry_price,
            'exit_price': exit_price,
            'ret': net_ret,
            'is_win': (net_ret > 0),
            'exit_type': 'END'
        })
        
    n_trades = len(trades)
    if n_trades > 0:
        rets = np.array([tr['ret'] for tr in trades])
        win_rate = np.mean([tr['is_win'] for tr in trades])
        cum_ret = (capital - initial) / initial
        test_years = n / (365.25 * 24)
        trades_per_year = n_trades / max(test_years, 0.1)
        sharpe = (np.mean(rets) / (np.std(rets) + 1e-9)) * np.sqrt(trades_per_year)
    else:
        win_rate = 0.0
        cum_ret = 0.0
        sharpe = 0.0
        
    return {
        'trades': trades,
        'n_trades': n_trades,
        'win_rate': win_rate,
        'cum_ret': cum_ret,
        'sharpe': sharpe,
        'final_equity': capital,
        'equity_curve': equity
    }

# Check all models
data = load_benchmark_data(num_features=36)
test_df = data['test_df']
X_test = data['X_test']
y_test = data['y_test']

# Models:
xgb_clf = xgb.XGBClassifier()
xgb_clf.load_model(os.path.join(MODELS_DIR, 'xgboost_champion.json'))
p_xgb = xgb_clf.predict_proba(X_test)[:, 1]

blstm_m = tf.keras.models.load_model(os.path.join(MODELS_DIR, 'blstm_champion.keras'), custom_objects={'TemporalAttention': TemporalAttention})
X_te_24, y_te_24 = create_sequences(X_test[:, :24], y_test, window=24)
p_blstm = blstm_m.predict(X_te_24, verbose=0).flatten()

lstm_m = tf.keras.models.load_model(os.path.join(MODELS_DIR, 'lstm_champion.keras'))
X_te_48, y_te_48 = create_sequences(X_test[:, :24], y_test, window=48)
p_lstm = lstm_m.predict(X_te_48, verbose=0).flatten()

svm_b = joblib.load(os.path.join(MODELS_DIR, 'svm_champion.joblib'))
p_svm = svm_b['calibrated_model'].predict_proba(svm_b['nystroem'].transform(X_test[:, :24]))[:, 1]

sar_b = joblib.load(os.path.join(MODELS_DIR, 'sarimax_champion.joblib'))
te_fore = sar_b['results'].get_forecast(steps=len(test_df), exog=X_test[:, sar_b['exog_idx']])
p_sar = sar_b['calibrator'].predict_proba(sar_b['mu_scaler'].transform(te_fore.predicted_mean.reshape(-1,1)))[:, 1]

models = {
    "BLSTM": (p_blstm, test_df.iloc[23:].reset_index(drop=True), y_te_24),
    "XGBoost": (p_xgb, test_df, y_test),
    "LSTM": (p_lstm, test_df.iloc[47:].reset_index(drop=True), y_te_48),
    "SVM": (p_svm, test_df, y_test),
    "SARIMAX": (p_sar, test_df, y_test)
}

results = {}
for name, (prob, t_slice, y_true) in models.items():
    print(f"\n==================== {name} ====================")
    sweep = []
    best_tau = 0.50
    best_wr = 0.0
    best_res = None
    
    for tau in np.arange(0.50, 0.88, 0.02):
        res = simulate_sequential(prob, t_slice, tau)
        if res['n_trades'] >= 15:
            sweep.append({
                'tau': float(round(tau, 2)),
                'trades': res['n_trades'],
                'win_rate': float(res['win_rate']),
                'net_return': float(res['cum_ret']),
                'sharpe': float(res['sharpe'])
            })
            # Select best tau: prioritize Win Rate, tie-break on Net Return
            if res['win_rate'] > best_wr or (res['win_rate'] == best_wr and res['cum_ret'] > (best_res['cum_ret'] if best_res else -999)):
                best_wr = res['win_rate']
                best_tau = float(round(tau, 2))
                best_res = res
                
    if best_res is None:
        # Fallback to tau with most trades
        best_res = simulate_sequential(prob, t_slice, 0.50)
        best_tau = 0.50
        
    acc = accuracy_score(y_true, (prob >= 0.50).astype(int))
    auc = roc_auc_score(y_true, prob)
    print(f"Accuracy: {acc*100:.2f}% | AUC: {auc:.4f}")
    print(f"Optimal tau*: {best_tau:.2f} | Trades: {best_res['n_trades']} | Win Rate: {best_res['win_rate']*100:.2f}% | Net Return: {best_res['cum_ret']*100:+.2f}% | Sharpe: {best_res['sharpe']:.2f}")
    
    results[name] = {
        'accuracy': float(acc),
        'roc_auc': float(auc),
        'best_tau': float(best_tau),
        'best_trades': int(best_res['n_trades']),
        'win_rate': float(best_res['win_rate']),
        'net_return': float(best_res['cum_ret']),
        'sharpe': float(best_res['sharpe']),
        'sweep': sweep
    }

print("\n\nAll results summary:")
print(json.dumps({k: {m: v[m] for m in ['accuracy', 'roc_auc', 'best_tau', 'win_rate', 'best_trades', 'net_return', 'sharpe']} for k, v in results.items()}, indent=2))
