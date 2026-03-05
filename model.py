import pandas as pd
from cassandra.cluster import Cluster
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import train_test_split
import joblib

cluster = Cluster(["127.0.0.1"], port=9042)
session = cluster.connect("monitor")

query = "SELECT gpu_clock_mhz, gpu_temp_c, ram_gb, fps FROM telemetry_cleaned"
rows = session.execute(query)

df = pd.DataFrame(list(rows))

cluster.shutdown()

if not df.empty:
    X = df[["gpu_clock_mhz", "gpu_temp_c", "ram_gb"]]
    y = df["fps"]

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2)

    model = LinearRegression()
    model.fit(X_train, y_train)

    print(f"Model trained on {len(df)} rows")
    print(f"Intercept: {model.intercept_}")
    print(f"Coefficients: {model.coef_}")

    r_squared = model.score(X_test, y_test)
    print(f"R-squared value: {r_squared:.4f}")
    joblib.dump(model, "telemetry_fps_model.pkl")
else:
    print("No data found in Cassandra!")
