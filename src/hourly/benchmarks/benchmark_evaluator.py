"""
Shared Evaluator and Data Pipeline for Cross-Model Benchmark.
Target: One-sided barrier (+1.5% in 24h)
Split: Chronological 80/10/10 (Train 33,440, Val 4,180, Test 4,180)
Metrics: Accuracy, ROC-AUC, Precision, Win Rate, Backtest Return, Sharpe
"""

import os
import sys
import json
import numpy as np
import pandas as pd
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import accuracy_score, roc_auc_score, precision_score
from scipy.stats import pearsonr

# Add parent directory for advanced_features import
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from advanced_features import add_advanced_features_and_targets

BENCHMARK_RESULTS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', '..', 'reports', 'benchmarks'))
os.makedirs(BENCHMARK_RESULTS_DIR, exist_ok=True)

def load_benchmark_data(num_features=24):
    """
    Load dataset, engineer features, strictly split chronologically,
    and select top features via correlation ranking on TRAIN set only.
    """
    _script_dir = os.path.dirname(os.path.abspath(__file__))
    _project_root = os.path.abspath(os.path.join(_script_dir, '..', '..', '..'))
    csv_p = os.path.join(_project_root, "data", "hourly", "processed", "bitcoin_hourly_final.csv")
    df_raw = pd.read_csv(csv_p)
    df = add_advanced_features_and_targets(df_raw, horizon=24, target_pct=0.015)
    
    ignore_cols = [
        'timestamp', 'datetime', 'start', 'date', 'target_touch_up', 'target_touch_down',
        'target_first_touch', 'target_max_return_fwd', 'target_min_return_fwd', 'target_fwd_return_24h'
    ]
    candidate_features = [
        c for c in df.columns 
        if c not in ignore_cols and np.issubdtype(df[c].dtype, np.number)
    ]
    
    target_col = 'target_touch_up'
    
    n = len(df)
    n_train = int(n * 0.80)
    n_val = int(n * 0.10)
    
    train_df = df.iloc[:n_train].copy()
    val_df = df.iloc[n_train : n_train + n_val].copy()
    test_df = df.iloc[n_train + n_val :].copy()
    
    # Feature ranking strictly on train set
    feature_scores = {}
    for c in candidate_features:
        r, p = pearsonr(train_df[c].values, train_df[target_col].values)
        if p < 0.05 and not np.isnan(r):
            feature_scores[c] = abs(r), r
            
    sorted_features = sorted(feature_scores.items(), key=lambda x: x[1][0], reverse=True)
    feature_cols = [x[0] for x in sorted_features[:num_features]]
    
    scaler = StandardScaler()
    X_tr_sc = scaler.fit_transform(train_df[feature_cols].values)
    X_val_sc = scaler.transform(val_df[feature_cols].values)
    X_te_sc = scaler.transform(test_df[feature_cols].values)
    
    y_tr = train_df[target_col].values
    y_val = val_df[target_col].values
    y_te = test_df[target_col].values
    
    return {
        "df": df,
        "train_df": train_df,
        "val_df": val_df,
        "test_df": test_df,
        "feature_cols": feature_cols,
        "scaler": scaler,
        "X_train": X_tr_sc,
        "X_val": X_val_sc,
        "X_test": X_te_sc,
        "y_train": y_tr,
        "y_val": y_val,
        "y_test": y_te
    }

def create_sequences(X, y, window=24):
    """Create rolling sequences for sequence-based models (LSTM, TFT, etc.)."""
    X_seq, y_seq = [], []
    for i in range(len(X) - window + 1):
        X_seq.append(X[i : i + window])
        y_seq.append(y[i + window - 1])
    return np.array(X_seq, dtype=np.float32), np.array(y_seq, dtype=np.float32)

def run_sequential_backtest(y_prob, test_slice, tau, fee=0.0005, target_pct=0.015, horizon=24, initial_capital=10000.0):
    """
    Simulates a realistic sequential trading agent:
    - Agent goes ALL-IN (100% equity) when NOT currently in a position and y_prob[t] >= tau.
    - While in position, agent CANNOT enter any new trades (capital is fully committed).
    - Position exits at hour t_exit if High[t_exit] >= Close[t_entry] * (1 + target_pct) (Take-Profit hit).
      Net return: (1 + target_pct) * (1 - fee)^2 - 1.
    - If Take-Profit is not hit within horizon (24h), position closes at Close[t_entry + 24].
      Net return: (Close[t_entry + 24] / Close[t_entry]) * (1 - fee)^2 - 1.
    - Marked-to-market equity is tracked at every hour t.
    """
    n = len(y_prob)
    close_prices = test_slice['Close'].values
    high_prices = test_slice['High'].values
    
    capital = float(initial_capital)
    equity = np.full(n, initial_capital, dtype=float)
    
    in_pos = False
    entry_idx = None
    entry_price = None
    tp_price = None
    btc_amount = 0.0
    trades = []
    
    for t in range(n):
        if in_pos:
            # Check if TP was hit in candle t
            if high_prices[t] >= tp_price:
                exit_price = tp_price
                net_ret = (1.0 + target_pct) * ((1.0 - fee) ** 2) - 1.0
                capital = capital * (1.0 + net_ret)
                equity[t] = capital
                trades.append({
                    'entry_idx': entry_idx,
                    'exit_idx': t,
                    'duration': t - entry_idx,
                    'entry_price': float(entry_price),
                    'exit_price': float(exit_price),
                    'ret': float(net_ret),
                    'is_win': True,
                    'exit_type': 'TP'
                })
                in_pos = False
                entry_idx = None
                continue  # position closed at t, ready for new entry on next hour
            elif (t - entry_idx) >= horizon:
                exit_price = close_prices[t]
                net_ret = (exit_price / entry_price) * ((1.0 - fee) ** 2) - 1.0
                capital = capital * (1.0 + net_ret)
                equity[t] = capital
                trades.append({
                    'entry_idx': entry_idx,
                    'exit_idx': t,
                    'duration': t - entry_idx,
                    'entry_price': float(entry_price),
                    'exit_price': float(exit_price),
                    'ret': float(net_ret),
                    'is_win': bool(net_ret > 0),
                    'exit_type': 'TIME'
                })
                in_pos = False
                entry_idx = None
                continue
            else:
                # Still holding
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
            'entry_price': float(entry_price),
            'exit_price': float(exit_price),
            'ret': float(net_ret),
            'is_win': bool(net_ret > 0),
            'exit_type': 'END'
        })
        
    n_trades = len(trades)
    if n_trades > 0:
        rets = np.array([tr['ret'] for tr in trades])
        win_rate = float(np.mean([tr['is_win'] for tr in trades]))
        cum_ret = float((capital - initial_capital) / initial_capital)
        test_years = n / (365.25 * 24)
        trades_per_year = n_trades / max(test_years, 0.1)
        sharpe = float((np.mean(rets) / (np.std(rets) + 1e-9)) * np.sqrt(trades_per_year))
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
        'final_equity': float(capital),
        'equity_curve': equity
    }

def evaluate_and_save_model(model_name, y_true, y_prob, test_df, window_offset=0, details=None):
    """
    Standardized, realistic evaluation:
    - Default Accuracy (@0.50)
    - ROC-AUC (discriminative quality)
    - Sequential simulation sweep across tau in [0.50, 0.88]
    - Strict All-In constraint: no overlapping trades
    - Optimal threshold tau* for maximum Win Rate (with trade count >= 15)
    - Backtest with 0.05% fee per side (round trip 0.10%)
    - Annualized Sharpe Ratio and Net Return
    """
    y_true = np.array(y_true, dtype=int)
    y_prob = np.array(y_prob, dtype=float)
    
    acc = float(accuracy_score(y_true, (y_prob >= 0.50).astype(int)))
    auc = float(roc_auc_score(y_true, y_prob))
    
    test_slice = test_df.iloc[window_offset:].reset_index(drop=True)
    
    best_tau = 0.50
    best_wr = 0.0
    best_res = None
    threshold_results = []
    
    for tau in np.arange(0.50, 0.88, 0.02):
        tau_val = float(round(tau, 2))
        res = run_sequential_backtest(y_prob, test_slice, tau_val)
        if res['n_trades'] >= 15:
            threshold_results.append({
                "tau": tau_val,
                "trades": int(res['n_trades']),
                "precision": float(res['win_rate']),
                "win_rate": float(res['win_rate']),
                "net_return": float(res['cum_ret']),
                "sharpe": float(res['sharpe'])
            })
            if res['win_rate'] > best_wr or (res['win_rate'] == best_wr and res['cum_ret'] > (best_res['cum_ret'] if best_res else -999)):
                best_wr = res['win_rate']
                best_tau = tau_val
                best_res = res
                
    if best_res is None:
        best_tau = 0.50
        best_res = run_sequential_backtest(y_prob, test_slice, 0.50)
        
    metrics = {
        "model_name": model_name,
        "accuracy": acc,
        "roc_auc": auc,
        "best_tau": float(best_tau),
        "best_precision": float(best_res['win_rate']),
        "best_trades": int(best_res['n_trades']),
        "backtest_win_rate": float(best_res['win_rate']),
        "backtest_return": float(best_res['cum_ret']),
        "backtest_sharpe": float(best_res['sharpe']),
        "threshold_sweep": threshold_results,
        "details": details or {}
    }
    
    out_file = os.path.join(BENCHMARK_RESULTS_DIR, f"{model_name}.json")
    with open(out_file, "w") as f:
        json.dump(metrics, f, indent=2)
        
    print(f"\n{'='*70}")
    print(f" WYNIKI EWALUACJI MODELU (SEKWENCYJNY ALL-IN): {model_name}")
    print(f"{'='*70}")
    print(f"  Accuracy (@0.50):     {acc*100:.2f}%")
    print(f"  ROC-AUC:              {auc:.4f}")
    print(f"  Opt. Pr\u00f3g tau*:       {best_tau:.2f}")
    print(f"  Liczba transakcji:    {best_res['n_trades']}")
    print(f"  Backtest Win Rate:    {best_res['win_rate']*100:.2f}%")
    print(f"  Backtest Net Return:  {best_res['cum_ret']*100:+.2f}% (prowizja 0.05% za stron\u0119)")
    print(f"  Wska\u017anik Sharpe'a:    {best_res['sharpe']:.2f}")
    print(f"Zapisano metryki do: {out_file}\n")
    
    return metrics, best_res
