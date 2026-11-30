import os
import sys
import json
import numpy as np
import pandas as pd
import joblib
import xgboost as xgb
import tensorflow as tf

sys.path.append(r"c:\Users\bartl\OneDrive\Pulpit\magisterka\src\hourly\benchmarks")
from benchmark_evaluator import load_benchmark_data, create_sequences

MODELS_DIR = r"c:\Users\bartl\OneDrive\Pulpit\magisterka\models\benchmarks"
FEE = 0.0005  # 0.05% taker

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
        # 1. If in position, check for exit
        if in_pos:
            # Check if TP was hit in candle t
            if high_prices[t] >= tp_price:
                # TP exit
                exit_price = tp_price
                gross_ret = (exit_price - entry_price) / entry_price
                # Net return with fees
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
                continue  # position closed at t, next entry earliest at t+1
                
            elif (t - entry_idx) >= horizon:
                # Time limit expired (24h)
                exit_price = close_prices[t]
                gross_ret = (exit_price - entry_price) / entry_price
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
                # Still holding
                equity[t] = btc_amount * close_prices[t] * (1.0 - fee)
                continue
                
        # 2. If NOT in position, check if model triggers entry at close of candle t
        if not in_pos:
            equity[t] = capital
            if y_prob[t] >= tau and (t < n - 1):
                in_pos = True
                entry_idx = t
                entry_price = close_prices[t]
                tp_price = entry_price * (1.0 + target_pct)
                btc_amount = (capital * (1.0 - fee)) / entry_price
                
    # Close any open trade at the end of simulation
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
        # Annualized Sharpe ratio based on trade returns scaled to annual trade frequency
        # Test period in hours: n hours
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

print("Running test on data...")
data = load_benchmark_data(num_features=36)
test_df = data['test_df']
X_test = data['X_test']
y_test = data['y_test']

# Load XGBoost
xgb_clf = xgb.XGBClassifier()
xgb_clf.load_model(os.path.join(MODELS_DIR, 'xgboost_champion.json'))
p_xgb = xgb_clf.predict_proba(X_test)[:, 1]

for tau in [0.55, 0.60, 0.65, 0.70]:
    res = simulate_sequential(p_xgb, test_df, tau)
    print(f"XGB tau={tau:.2f} -> Trades: {res['n_trades']}, WR: {res['win_rate']*100:.2f}%, Net: {res['cum_ret']*100:+.2f}%, Sharpe: {res['sharpe']:.2f}")
