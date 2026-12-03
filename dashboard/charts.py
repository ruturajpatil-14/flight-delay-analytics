"""Plotly charts with shared formatting and sample sizes in hover text."""

import plotly.express as px
import plotly.graph_objects as go

from dashboard.metrics import METRICS, format_metric

TEAL = "#087a83"
BLUE = "#244e77"
AMBER = "#ac5a10"
INK = "#13293d"
GRID = "#dae5ee"
CAUSE_COLORS = ["#087a83", "#244e77", "#528884", "#85662d", "#667789"]


def metric_label(metric):
    label, _, _, unit = METRICS[metric]
    return f"{label} ({unit})"


def styled(fig, height):
    fig.update_layout(
        height=height,
        margin=dict(l=6, r=12, t=18, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=INK, size=13),
        hoverlabel=dict(bgcolor="#ffffff", font_color=INK),
        legend=dict(orientation="h", y=1.10, x=0, title=None),
    )
    fig.update_xaxes(gridcolor=GRID, zerolinecolor=GRID, automargin=True)
    fig.update_yaxes(gridcolor=GRID, zerolinecolor=GRID, automargin=True)
    return fig


def hour_chart(hours, metric, extrema=(), height=294):
    hours = hours.set_index("departure_hour").reindex(range(24))
    fig = go.Figure(go.Scatter(
        x=hours.index,
        y=hours[metric],
        mode="lines+markers",
        line=dict(color=TEAL, width=3),
        marker=dict(size=7),
        customdata=hours[["completed_flights", "scheduled_flights"]],
        text=[format_metric(value, metric) for value in hours[metric]],
        hovertemplate=(
            "%{x:02d}:00 local · %{text}<br>%{customdata[0]:,.0f} completed"
            "<br>%{customdata[1]:,.0f} scheduled<extra></extra>"
        ),
        showlegend=False,
    ))
    for role, row, color in extrema:
        fig.add_scatter(
            x=[row["departure_hour"]],
            y=[row[metric]],
            name=role,
            mode="markers",
            marker=dict(color=color, size=14, line=dict(color="#ffffff", width=2)),
            hovertemplate=(
                f"{role} · {format_metric(row[metric], metric)}"
                f"<br>{int(row['completed_flights']):,} completed<extra></extra>"
            ),
        )
    fig.update_xaxes(
        title="Scheduled departure · origin local time",
        tickvals=list(range(0, 24, 3)),
        ticktext=[f"{hour:02d}:00" for hour in range(0, 24, 3)],
        range=[-0.4, 23.4],
        showgrid=False,
    )
    fig.update_yaxes(title=metric_label(metric), ticksuffix="%" if METRICS[metric][3] == "%" else "")
    return styled(fig, height)


def ranked_flights(frame, label, metric, *, limit=12):
    shown = frame.dropna(subset=[metric]).head(limit)
    count_labels = {"late_arrivals": "Late arrivals (flights)", "completed_flights": "Completed flights"}
    is_count = metric in count_labels
    value_label = count_labels[metric] if is_count else metric_label(metric)
    values = (
        [f"{int(x):,}" for x in shown[metric]] if is_count
        else [format_metric(x, metric) for x in shown[metric]]
    )
    if "city" in shown.columns:
        hover_labels = shown[label] + " · " + shown["city"].fillna("City unavailable")
    elif "airline_name" in shown.columns:
        hover_labels = shown[label] + " · " + shown["airline_name"].fillna("Name unavailable")
    else:
        hover_labels = shown[label]
    hover_values = shown.assign(
        late_rate_display=[format_metric(value, "late_arrival_rate") for value in shown["late_arrival_rate"]]
    )
    fig = go.Figure(go.Bar(
        x=shown[metric],
        y=shown[label],
        orientation="h",
        marker_color=BLUE,
        text=values,
        textposition="outside",
        cliponaxis=False,
        hovertext=hover_labels,
        customdata=hover_values[["completed_flights", "late_arrivals", "late_rate_display"]],
        hovertemplate=(
            "%{hovertext}<br>" + value_label + ": %{text}<br>"
            "%{customdata[0]:,.0f} completed · %{customdata[1]:,.0f} late"
            "<br>%{customdata[2]:.2f}% late<extra></extra>"
        ),
    ))
    fig.update_yaxes(autorange="reversed", showgrid=False)
    fig.update_xaxes(title=value_label, ticksuffix="%" if not is_count and METRICS[metric][3] == "%" else "")
    return styled(fig, max(248, 33 * len(shown) + 64))


def airport_scatter(frame):
    fig = px.scatter(
        frame.dropna(subset=["late_arrival_rate"]),
        x="completed_flights",
        y="late_arrival_rate",
        hover_name="airport_code",
        custom_data=["city", "late_arrivals"],
        log_x=True,
        render_mode="svg",
    )
    fig.update_traces(
        marker=dict(color=TEAL, size=8, opacity=0.68),
        hovertemplate=(
            "%{hovertext} · %{customdata[0]}<br>%{x:,.0f} completed"
            "<br>%{y:.2f}% late · %{customdata[1]:,.0f} late arrivals<extra></extra>"
        ),
    )
    fig.update_xaxes(title="Completed flights (log scale)")
    fig.update_yaxes(title="Late arrivals (%)", ticksuffix="%")
    return styled(fig, 346)


def cause_chart(causes, metric, *, by_airline=False):
    metric_label = "Share of reported minutes (%)" if metric == "share" else "Reported delay minutes"
    hover = {
        "cause": False,
        "minutes": ":,.0f",
        "share": ":.2f",
    }
    labels = dict(cause="Cause", airline_code="Airline", minutes="Minutes", share="Share (%)")
    if by_airline:
        order = causes.groupby("airline_code")["minutes"].sum().sort_values(ascending=False).index
        fig = px.bar(
            causes, x=metric, y="airline_code", color="cause", orientation="h", barmode="stack",
            category_orders={"airline_code": list(order), "cause": list(causes["cause"].unique())},
            color_discrete_sequence=CAUSE_COLORS, labels=labels, hover_data=hover,
        )
    else:
        causes = causes.sort_values("minutes", ascending=False, na_position="last")
        fig = px.bar(
            causes, x=metric, y="cause", orientation="h", labels=labels,
            color_discrete_sequence=[TEAL], hover_data=hover,
        )
    fig.update_xaxes(title=metric_label, ticksuffix="%" if metric == "share" else "")
    fig.update_yaxes(title=None, autorange="reversed", showgrid=False)
    groups = causes["airline_code"].nunique() if by_airline else causes["cause"].nunique()
    if by_airline:
        height = max(320, 30 * groups + 108)
        return styled(fig, height).update_layout(margin_t=54)
    return styled(fig, max(252, 36 * groups + 72))
