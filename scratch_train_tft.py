import os
import sys
import json
import time
import numpy as np
import tensorflow as tf
from tensorflow.keras import layers, regularizers, optimizers, callbacks
from sklearn.metrics import accuracy_score, roc_auc_score

sys.path.append(r"c:\Users\bartl\OneDrive\Pulpit\magisterka\src\hourly\benchmarks")
from benchmark_evaluator import load_benchmark_data, create_sequences

MODELS_DIR = r"c:\Users\bartl\OneDrive\Pulpit\magisterka\models\benchmarks"

class GLU(layers.Layer):
    def __init__(self, units, **kwargs):
        super().__init__(**kwargs)
        self.units = units
        self.dense = layers.Dense(units * 2)
    def call(self, inputs):
        projected = self.dense(inputs)
        return projected[..., :self.units] * tf.sigmoid(projected[..., self.units:])

class GRN(layers.Layer):
    def __init__(self, units, dropout_rate=0.1, **kwargs):
        super().__init__(**kwargs)
        self.units = units
        self.dense1 = layers.Dense(units, activation='elu')
        self.dense2 = layers.Dense(units)
        self.dropout = layers.Dropout(dropout_rate)
        self.glu = GLU(units)
        self.ln = layers.LayerNormalization()
        self.res_proj = layers.Dense(units)
    def call(self, inputs):
        x = self.dense1(inputs)
        x = self.dense2(x)
        x = self.dropout(x)
        x = self.glu(x)
        res = self.res_proj(inputs)
        return self.ln(x + res)

class VariableSelectionNetwork(layers.Layer):
    def __init__(self, num_features, units, dropout_rate=0.1, **kwargs):
        super().__init__(**kwargs)
        self.num_features = num_features
        self.units = units
        self.grn_weights = GRN(num_features, dropout_rate)
        self.feature_proj = layers.Dense(units)
        self.post_grn = GRN(units, dropout_rate)
        self.softmax = layers.Softmax(axis=-1)
    def call(self, inputs):
        weights = self.softmax(self.grn_weights(inputs))
        expanded_weights = tf.expand_dims(weights, -1)
        feat_expanded = tf.expand_dims(inputs, -1)
        weighted_features = feat_expanded * expanded_weights
        projected = self.feature_proj(weighted_features)
        summed = tf.reduce_sum(projected, axis=-2)
        return self.post_grn(summed)

def build_tft_model(input_shape, d_model=48, num_heads=4, dropout_rate=0.4, lr=0.0005):
    inputs = layers.Input(shape=input_shape)
    vsn = VariableSelectionNetwork(input_shape[1], d_model, dropout_rate)(inputs)
    lstm_enc = layers.LSTM(d_model, return_sequences=True)(vsn)
    mha = layers.MultiHeadAttention(num_heads=num_heads, key_dim=d_model // num_heads, dropout=dropout_rate)(lstm_enc, lstm_enc)
    gate_mha = layers.LayerNormalization()(layers.add([lstm_enc, mha]))
    grn_pool = GRN(d_model, dropout_rate)(gate_mha)
    pooled = layers.GlobalAveragePooling1D()(grn_pool)
    dense_fc = layers.Dense(32, activation='relu')(pooled)
    drop = layers.Dropout(dropout_rate)(dense_fc)
    outputs = layers.Dense(1, activation='sigmoid')(drop)
    model = tf.keras.Model(inputs=inputs, outputs=outputs, name="TFT_Champion")
    model.compile(
        optimizer=optimizers.Adam(learning_rate=lr),
        loss="binary_crossentropy",
        metrics=["accuracy", tf.keras.metrics.AUC(name="auc")]
    )
    return model

print("Loading data for TFT...")
data = load_benchmark_data(num_features=24)
X_train_sc, y_train = data["X_train"], data["y_train"]
X_val_sc, y_val = data["X_val"], data["y_val"]
X_test_sc, y_test = data["X_test"], data["y_test"]
test_df = data["test_df"]

window = 24
X_tr_seq, y_tr_seq = create_sequences(X_train_sc, y_train, window=window)
X_val_seq, y_val_seq = create_sequences(X_val_sc, y_val, window=window)
X_te_seq, y_te_seq = create_sequences(X_test_sc, y_test, window=window)

print(f"Training TFT champion (W=24, d=48, heads=4)...")
model = build_tft_model((window, 24), d_model=48, num_heads=4, dropout_rate=0.4, lr=0.0005)
early_stop = callbacks.EarlyStopping(monitor="val_auc", mode="max", patience=6, restore_best_weights=True)
model.fit(X_tr_seq, y_tr_seq, validation_data=(X_val_seq, y_val_seq), epochs=15, batch_size=128, callbacks=[early_stop], verbose=1)

tft_path = os.path.join(MODELS_DIR, "tft_champion.keras")
model.save(tft_path)
print(f"Saved TFT model to: {tft_path}")

p_tft = model.predict(X_te_seq, verbose=0).flatten()
acc = accuracy_score(y_te_seq, (p_tft >= 0.50).astype(int))
auc = roc_auc_score(y_te_seq, p_tft)
print(f"TFT Test Acc: {acc*100:.2f}%, AUC: {auc:.4f}")
