import dash
from dash import dcc, html
import plotly.graph_objs as go
import pandas as pd
from cassandra.cluster import Cluster
import joblib

app = dash.Dash(__name__)

try:
    model = joblib.load("telemetry_fps_model.pkl")
    model_loaded = True
except Exception as e:
    model_loaded = False
    print(f"Error loading model: {e}")


def get_data_from_cassandra():
    try:
        cluster = Cluster(["127.0.0.1"], port=9042)
        session = cluster.connect("monitor")

        query = "SELECT gpu_clock_mhz, gpu_temp_c, ram_gb, fps FROM telemetry_cleaned LIMIT 1000"
        rows = session.execute(query)
        df = pd.DataFrame(list(rows))

        cluster.shutdown()
        return df
    except Exception as e:
        print(f"Error fetching data: {e}")
        return pd.DataFrame()


def build_figure():
    df = get_data_from_cassandra()

    if df.empty or not model_loaded:
        empty_fig = go.Figure()
        empty_fig.update_layout(
            title="No data available",
            xaxis_title="Actual FPS",
            yaxis_title="Predicted FPS",
        )
        return empty_fig

    X = df[["gpu_clock_mhz", "gpu_temp_c", "ram_gb"]]
    y_actual = df["fps"]
    y_pred = model.predict(X)

    fig = go.Figure()

    fig.add_trace(
        go.Scatter(
            x=y_actual,
            y=y_pred,
            mode="markers",
            marker=dict(
                color="#0000ff",
                size=6,
                opacity=0.6,
                line=dict(width=0.5, color="white"),
            ),
            name="Predictions",
            hovertemplate="<b>Actual:</b> %{x:.2f} FPS<br><b>Predicted:</b> %{y:.2f} FPS<extra></extra>",
        )
    )

    min_val = min(y_actual.min(), y_pred.min())
    max_val = max(y_actual.max(), y_pred.max())

    fig.add_trace(
        go.Scatter(
            x=[min_val, max_val],
            y=[min_val, max_val],
            mode="lines",
            line=dict(color="#ff0000", dash="dash", width=2),
            name="Perfect Prediction",
            hoverinfo="skip",
        )
    )

    fig.update_layout(
        title=dict(
            text=f"Actual vs Predicted FPS",
            x=0.5,
            xanchor="center",
        ),
        xaxis_title="Actual FPS",
        yaxis_title="Predicted FPS",
        hovermode="closest",
        showlegend=True,
        legend=dict(
            yanchor="top",
            y=0.99,
            xanchor="left",
            x=0.01,
            bgcolor="rgba(255,255,255,0.8)",
        ),
        paper_bgcolor="white",
        font=dict(size=12),
    )

    fig.update_xaxes(showgrid=True, gridwidth=1, gridcolor="lightgray")
    fig.update_yaxes(showgrid=True, gridwidth=1, gridcolor="lightgray")

    return fig


app.layout = html.Div(
    [
        dcc.Graph(id="actual-vs-predicted", figure=build_figure()),
    ],
)


if __name__ == "__main__":
    app.run(debug=True, host="127.0.0.1", port=8050)
