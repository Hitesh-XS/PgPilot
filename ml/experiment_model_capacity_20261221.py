exec(open("ml/evaluate_high_concurrency_repeat_20261221.py").read().split("models = {}")[0])

configs = {
    "baseline": {
        "n_estimators": 60,
        "max_depth": 4,
        "num_leaves": 15,
        "min_child_samples": 20,
        "learning_rate": 0.1,
    },
    "medium": {
        "n_estimators": 120,
        "max_depth": 6,
        "num_leaves": 31,
        "min_child_samples": 20,
        "learning_rate": 0.05,
    },
    "larger": {
        "n_estimators": 200,
        "max_depth": 7,
        "num_leaves": 63,
        "min_child_samples": 20,
        "learning_rate": 0.03,
    },
}

print(f"{'MODEL':12} {'P50 MAE':>10} {'P50 BIAS':>10} {'P95 PINBALL':>12} {'P95 COVER':>11}")

for name, params in configs.items():
    models = {}

    for q in (0.5, 0.95):
        model = lgb.LGBMRegressor(
            objective="quantile",
            alpha=q,
            verbosity=-1,
            **params,
        )
        model.fit(X_train, y_train)
        models[q] = model

    p50 = models[0.5].predict(X_test)
    p95 = models[0.95].predict(X_test)

    error = p50 - y_test
    residual = y_test - p95
    pinball = np.maximum(0.95 * residual, -0.05 * residual)

    print(
        f"{name:12} "
        f"{np.mean(np.abs(error))/1000:10.2f} "
        f"{np.mean(error)/1000:10.2f} "
        f"{np.mean(pinball)/1000:12.2f} "
        f"{np.mean(y_test <= p95):11.4f}"
    )
