"""Writes docs/diagrams/architecture.drawio (9 pages). Run: python scripts/generate_diagrams.py
Export: draw.io -x -f png -p <page, from 1> -o docs/diagrams/<n>.png docs/diagrams/architecture.drawio
"""

import pathlib
from xml.sax.saxutils import escape

OUT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "diagrams" / "architecture.drawio"

# One color meaning on every page
OURS = "#1971C2"  # built in this repo
EXT = "#E8590C"  # outside systems and people's tools
DATA = "#2B8A3E"  # data stores, queues, caches
INFRA = "#495057"  # hosting, CI, network
RED = "#C92A2A"  # failure path
GREY = "#868E96"
FILL = {OURS: "#E7F5FF", EXT: "#FFF4E6", DATA: "#EBFBEE", INFRA: "#F1F3F5", RED: "#FFF5F5"}

# AWS architecture icon colors (official categories)
AWS_COMPUTE = "#ED7100"
AWS_DB = "#C925D1"
AWS_STORAGE = "#7AA116"
AWS_NET = "#8C4FFF"
AWS_SEC = "#DD344C"
AWS_MGMT = "#E7157B"
AWS_APP = "#E7157B"


class Page:
    def __init__(self, key, name, w=1500, h=900):
        self.key, self.name, self.w, self.h = key, name, w, h
        self.cells, self.n = [], 1

    def id(self):
        self.n += 1
        return f"{self.key}{self.n}"

    def add(self, style, value="", x=0, y=0, w=120, h=60, parent="1", edge=False, src=None, tgt=None, points=None):
        cid = self.id()
        a = f'id="{cid}" value="{escape(value, {chr(34): "&quot;"})}" style="{style}" parent="{parent}"'
        if edge:
            a += ' edge="1"' + (f' source="{src}"' if src else "") + (f' target="{tgt}"' if tgt else "")
            pts = ""
            if points:
                pts = '<Array as="points">' + "".join(f'<mxPoint x="{px}" y="{py}"/>' for px, py in points) + "</Array>"
            geo = f'<mxGeometry relative="1" as="geometry">{pts}</mxGeometry>'
        else:
            a += ' vertex="1"'
            geo = f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/>'
        self.cells.append(f"<mxCell {a}>{geo}</mxCell>")
        return cid

    def title(self, text, sub=""):
        self.add("text;html=1;fontSize=20;fontStyle=1;align=left;verticalAlign=middle;", text, 40, 16, 1000, 32)
        if sub:
            self.add(
                "text;html=1;fontSize=12;fontColor=#495057;align=left;verticalAlign=middle;", sub, 40, 46, 1300, 22
            )

    def box(self, label, x, y, w, h, color, bold=False, size=12):
        return self.add(
            f"rounded=1;arcSize=8;html=1;whiteSpace=wrap;fillColor={FILL.get(color, '#FFFFFF')};strokeColor={color};"
            f"strokeWidth=1.5;fontSize={size};{'fontStyle=1;' if bold else ''}",
            label,
            x,
            y,
            w,
            h,
        )

    def db(self, label, x, y, w=120, h=74, color=DATA):
        return self.add(
            f"shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;html=1;whiteSpace=wrap;fillColor={FILL[color]};"
            f"strokeColor={color};strokeWidth=1.5;fontSize=11;",
            label,
            x,
            y,
            w,
            h,
        )

    def queue(self, label, x, y, w=150, h=48):
        return self.add(
            f"shape=mxgraph.basic.layered_rect;dx=8;html=1;whiteSpace=wrap;fillColor={FILL[DATA]};strokeColor={DATA};"
            "strokeWidth=1.5;fontSize=11;",
            label,
            x,
            y,
            w,
            h,
        )

    def redis(self, label, x, y, size=54):
        # Official Redis logo shape from the draw.io "mscae" / "cisco" set is not stable; use the AWS ElastiCache icon.
        return self.aws("elasticache_for_redis", label, x, y, AWS_DB, size)

    def group(self, label, x, y, w, h, color, dashed=True):
        return self.add(
            f"rounded=1;arcSize=3;html=1;fillColor=none;{'dashed=1;' if dashed else ''}strokeColor={color};strokeWidth=2;"
            f"verticalAlign=top;align=left;spacingLeft=10;spacingTop=4;fontStyle=1;fontColor={color};fontSize=12;",
            label,
            x,
            y,
            w,
            h,
        )

    def aws_group(self, kind, label, x, y, w, h, stroke, dashed=False):
        icons = {
            "cloud": "group_aws_cloud_alt",
            "region": "group_region",
            "vpc": "group_vpc2",
            "public": "group_security_group",
            "private": "group_security_group",
            "az": None,
        }
        icon = icons.get(kind)
        style = (
            f"points=[];outlineConnect=0;html=1;whiteSpace=wrap;fontSize=12;fontStyle=1;container=1;collapsible=0;"
            f"recursiveResize=0;shape=mxgraph.aws4.group;grIcon=mxgraph.aws4.{icon};strokeColor={stroke};fillColor=none;"
            f"verticalAlign=top;align=left;spacingLeft=30;fontColor={stroke};{'dashed=1;' if dashed else 'dashed=0;'}"
            if icon
            else f"rounded=0;html=1;fillColor=none;dashed=1;strokeColor={stroke};verticalAlign=top;align=center;fontColor={stroke};fontSize=12;fontStyle=1;"
        )
        return self.add(style, label, x, y, w, h)

    def aws(self, res, label, x, y, color, size=54):
        return self.add(
            f"sketch=0;outlineConnect=0;fontColor=#232F3E;gradientColor=none;fillColor={color};strokeColor=#ffffff;dashed=0;"
            f"verticalLabelPosition=bottom;verticalAlign=top;align=center;html=1;fontSize=11;fontStyle=0;aspect=fixed;"
            f"shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.{res};labelBackgroundColor=#FFFFFF;",
            label,
            x,
            y,
            size,
            size,
        )

    def person(self, label, x, y):
        return self.add(
            "shape=umlActor;verticalLabelPosition=bottom;verticalAlign=top;html=1;outlineConnect=0;fontSize=12;"
            "strokeColor=#343A40;fillColor=#FFFFFF;",
            label,
            x,
            y,
            30,
            56,
        )

    def arrow(self, s, t, label="", color=GREY, dashed=False, points=None, both=False):
        return self.add(
            f"edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;endArrow=block;endFill=1;strokeColor={color};strokeWidth=1.5;"
            f"fontSize=10;labelBackgroundColor=#FFFFFF;{'dashed=1;' if dashed else ''}{'startArrow=block;startFill=1;' if both else ''}",
            label,
            edge=True,
            src=s,
            tgt=t,
            points=points,
        )

    def line(self, s, t, label=""):
        return self.add(
            f"endArrow=none;html=1;strokeColor={GREY};fontSize=10;labelBackgroundColor=#FFFFFF;",
            label,
            edge=True,
            src=s,
            tgt=t,
        )

    def text(self, label, x, y, w=300, h=24, size=11, bold=False, color="#212529", align="left"):
        return self.add(
            f"text;html=1;whiteSpace=wrap;align={align};verticalAlign=middle;fontSize={size};fontColor={color};"
            f"{'fontStyle=1;' if bold else ''}",
            label,
            x,
            y,
            w,
            h,
        )

    def legend(self, x, y):
        self.text("Legend", x, y, 120, 20, 12, True)
        for i, (c, t) in enumerate(
            [
                (OURS, "Built in this repo"),
                (EXT, "Outside system / user tool"),
                (DATA, "Data store / queue / cache"),
                (INFRA, "Hosting / CI / network"),
                (RED, "Failure path"),
            ]
        ):
            self.add(
                f"rounded=1;html=1;fillColor={FILL[c]};strokeColor={c};strokeWidth=1.5;", "", x, y + 26 + i * 22, 16, 14
            )
            self.text(t, x + 24, y + 21 + i * 22, 190, 22, 11)

    def table(self, title, fields, x, y, color=DATA, w=240):
        h = 26 + 16 * len(fields)
        cid = self.add(
            f"swimlane;fontStyle=1;startSize=26;fillColor={FILL.get(color, '#fff')};strokeColor={color};html=1;fontSize=12;",
            title,
            x,
            y,
            w,
            h,
        )
        self.add(
            "text;html=1;align=left;verticalAlign=top;spacingLeft=6;fontSize=10;whiteSpace=wrap;",
            "<br>".join(fields),
            0,
            26,
            w,
            h - 26,
            parent=cid,
        )
        return cid

    def az(self, path, label, x, y, size=50):
        return self.add(
            f"image;aspect=fixed;html=1;points=[];align=center;fontSize=11;image=img/lib/azure2/{path}.svg;"
            "verticalLabelPosition=bottom;verticalAlign=top;labelBackgroundColor=#FFFFFF;",
            label,
            x,
            y,
            size,
            size,
        )

    def phone(self, label, x, y, color=OURS):
        return self.add(
            f"shape=mxgraph.android.phone2;strokeWidth=2;html=1;fillColor={FILL[color]};strokeColor={color};"
            "verticalLabelPosition=bottom;verticalAlign=top;fontSize=11;whiteSpace=wrap;",
            label,
            x,
            y,
            50,
            90,
        )

    def state(self, label, x, y, color=OURS, w=150, h=50):
        return self.add(
            f"rounded=1;arcSize=30;html=1;whiteSpace=wrap;fillColor={FILL[color]};strokeColor={color};fontSize=11;",
            label,
            x,
            y,
            w,
            h,
        )

    def dot(self, x, y):
        return self.add("ellipse;html=1;fillColor=#212529;strokeColor=none;", "", x, y, 20, 20)

    def xml(self):
        edges = [c for c in self.cells if 'edge="1"' in c]
        others = [c for c in self.cells if 'edge="1"' not in c]
        body = '<mxCell id="0"/><mxCell id="1" parent="0"/>' + "".join(edges + others)
        return (
            f'<diagram id="{self.key}" name="{escape(self.name)}"><mxGraphModel dx="{self.w}" dy="{self.h}" grid="1" gridSize="10" '
            f'guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" pageWidth="{self.w}" '
            f'pageHeight="{self.h}" math="0" shadow="0"><root>{body}</root></mxGraphModel></diagram>'
        )


pages = []


def msg(p, xs, a, b, label, y, color="#212529"):
    p.add(
        f"endArrow=block;endFill=1;html=1;strokeColor={color};fontSize=10;labelBackgroundColor=#FFFFFF;verticalAlign=bottom;fontColor={color};",
        label,
        edge=True,
    )
    p.cells[-1] = p.cells[-1].replace(
        '<mxGeometry relative="1" as="geometry"></mxGeometry>',
        f'<mxGeometry relative="1" as="geometry"><mxPoint x="{xs[a]}" y="{y}" as="sourcePoint"/><mxPoint x="{xs[b]}" y="{y}" as="targetPoint"/></mxGeometry>'
        if a != b
        # A call to itself: a short loop to the right of the lifeline.
        else f'<mxGeometry relative="1" as="geometry"><mxPoint x="{xs[a]}" y="{y - 8}" as="sourcePoint"/><mxPoint x="{xs[a]}" y="{y + 8}" as="targetPoint"/>'
        f'<Array as="points"><mxPoint x="{xs[a] + 40}" y="{y - 8}"/><mxPoint x="{xs[a] + 40}" y="{y + 8}"/></Array></mxGeometry>',
    )


def lifelines(p, cols, top=90, gap=270, x0=60, height=780):
    xs = []
    for i, (n, c) in enumerate(cols):
        x = x0 + i * gap
        xs.append(x + 90)
        p.box(f"<b>{n}</b>", x, top, 180, 40, c)
        p.add(
            f"line;strokeWidth=1;direction=south;html=1;dashed=1;strokeColor={GREY};", "", x + 89, top + 40, 2, height
        )
    return xs



BRONZE, SILVER, GOLD = "#8C6D1F", "#868E96", "#E8A400"
FILL.update({BRONZE: "#F8F0E3", SILVER: "#F1F3F5", GOLD: "#FFF9DB"})

# ---------- 1. Context ----------
p = Page("ctx", "1 System context", 1400, 640)
p.title("System context", "Public trip records and a live event feed in; governed tables, a forecast and dashboards out")
tlc = p.box("NYC TLC<br>monthly trip files (parquet)", 60, 140, 220, 60, EXT)
feed = p.box("Live trip events<br>(dispatch systems)", 60, 330, 220, 60, EXT)
lh = p.box("<b>Taxi lakehouse</b><br>bronze, silver, gold on Delta<br>stream, quality, forecast", 520, 220, 280, 110, OURS, size=13)
an = p.person("Analyst", 1080, 120)
ops = p.person("Dispatch / ops", 1080, 300)
mle = p.person("ML engineer", 1080, 470)
p.arrow(tlc, lh, "monthly files")
p.arrow(feed, lh, "Kafka events")
p.arrow(lh, an, "gold tables, dashboard")
p.arrow(lh, ops, "live zone demand")
p.arrow(lh, mle, "features, MLflow models")
pages.append(p)

# ---------- 2. Containers ----------
p = Page("cont", "2 Containers", 1600, 820)
p.title("Containers (medallion)", "Same package runs locally (Spark 4.3 + Delta 4.5) and on Databricks (Auto Loader, Lakeflow, Unity Catalog)")
land = p.box("Landing<br>TLC parquet (Volume)", 40, 150, 170, 60, EXT)
kafka = p.queue("Kafka topic trip-events<br>(Redpanda / Event Hubs)", 40, 470, 210, 60)
prod = p.box("producer<br>replays real trips", 40, 640, 170, 50, OURS)
bz = p.box("<b>bronze</b><br>fhvhv, yellow (file log,<br>_rescued_data), trip_events", 330, 260, 210, 90, BRONZE)
sv = p.box("<b>silver</b><br>trips (MERGE on trip_id,<br>clustered by date, zone)", 640, 260, 210, 90, SILVER)
qz = p.box("<b>quality</b><br>quarantine, expectation<br>metrics, stream lag", 640, 450, 210, 80, RED)
gd = p.box("<b>gold</b><br>zone_hour_demand, daily KPIs,<br>borough flows, live demand", 950, 260, 230, 90, GOLD)
ml = p.box("forecast job<br>LightGBM, direct 7 days", 950, 470, 200, 60, OURS)
mlf = p.box("MLflow<br>experiments, registry (champion)", 1240, 470, 220, 60, INFRA)
fc = p.box("gold.demand_forecast", 950, 620, 200, 50, GOLD)
dash = p.box("Dashboard<br>Streamlit (delta-rs) /<br>Databricks AI/BI", 1260, 260, 200, 80, OURS)
uc = p.box("Unity Catalog: grants, masks,<br>row filters, lineage, tags", 640, 120, 300, 50, INFRA)
p.arrow(land, bz, "exactly once per file")
p.arrow(prod, kafka, "")
p.arrow(kafka, bz, "Structured Streaming", points=[(435, 500)])
p.arrow(bz, sv, "expectations")
p.arrow(sv, qz, "dropped rows", color=RED)
p.arrow(sv, gd, "")
p.arrow(bz, gd, "5-min windows, watermark", dashed=True, points=[(435, 400), (1065, 400)])
p.arrow(gd, ml, "")
p.arrow(ml, mlf, "")
p.arrow(ml, fc, "")
p.arrow(gd, dash, "")
pages.append(p)

# ---------- 3. Deployment ----------
p = Page("dep", "3 Deployment", 1500, 780)
p.title("Deployment on Azure Databricks", "deploy/terraform + databricks.yml (Asset Bundle)")
p.group("Azure: rg-taxi-lakehouse", 30, 90, 1060, 650, INFRA, dashed=False)
p.group("VNet (secure cluster connectivity, no public IPs)", 60, 130, 560, 300, "#0078D4")
p.box("Databricks workspace (Premium)<br>serverless jobs + Lakeflow pipeline", 90, 180, 280, 60, OURS)
p.box("job: bronze -> silver -> gold -> forecast<br>daily 06:30 ET", 90, 270, 280, 60, OURS)
p.box("job: live stream (continuous)", 90, 350, 280, 50, OURS)
p.az("storage/Storage_Accounts", "ADLS Gen2 (ZRS)<br>landing, catalog", 720, 160)
p.az("identity/Managed_Identities", "access connector<br>(UC storage credential)", 720, 300)
p.box("Event Hubs (Kafka endpoint)<br>trip-events, 8 partitions", 680, 440, 230, 60, DATA)
p.box("Unity Catalog metastore<br>catalog taxi: landing, bronze, silver,<br>gold, quality, ml + grants", 90, 480, 300, 80, INFRA)
p.box("Entra ID groups (SCIM)<br>data_platform, data_engineers,<br>analysts, ml_engineers", 1150, 160, 240, 80, EXT)
p.box("GitHub Actions<br>tests, bundle validate, deploy", 1150, 330, 240, 60, INFRA)
pages.append(p)

# ---------- 4. Data flow ----------
p = Page("df", "4 Data flow", 1600, 620)
p.title("Data flow", "Batch path (top) and live path (bottom); every layer is a Delta table")
row = [("TLC parquet", EXT), ("bronze.fhvhv / yellow<br>canonical types", BRONZE), ("expectations<br>8 rules", OURS),
       ("silver.trips<br>MERGE", SILVER), ("gold tables<br>replaceWhere per month", GOLD), ("forecast<br>MLflow", OURS)]
prev, boxes = None, []
for i, (t, c) in enumerate(row):
    b = p.box(t, 40 + i * 255, 140, 200, 70, c)
    boxes.append(b)
    if prev:
        p.arrow(prev, b, "")
    prev = b
q = p.box("quarantine<br>+ failed rule names", 550, 280, 200, 60, RED)
p.arrow(boxes[2], q, "dropped rows", color=RED)
live = [("producer", OURS), ("Kafka", DATA), ("bronze.trip_events", BRONZE), ("dedupe in 10-min<br>watermark", OURS),
        ("gold.live_zone_demand<br>5-min windows", GOLD), ("quality.stream_lag", RED)]
prev = None
for i, (t, c) in enumerate(live):
    b = p.box(t, 40 + i * 255, 440, 200, 70, c)
    if prev:
        p.arrow(prev, b, "")
    prev = b
pages.append(p)

# ---------- 5. Sequence ----------
p = Page("seq", "5 Sequence", 1700, 900)
p.title("Sequence: daily batch, with failure paths")
xs = lifelines(p, [("Scheduler", INFRA), ("bronze", BRONZE), ("silver", SILVER), ("Delta tables", DATA), ("gold", GOLD),
                   ("forecast", OURS)], gap=270, height=760)
y = 160
for a, b, label in [(0, 1, "run (06:30)"), (1, 3, "read file log"), (1, 1, "new files only; cast; rescue"),
                    (1, 3, "append rows, then log entry"), (0, 2, "run"), (2, 3, "stream new bronze rows"),
                    (2, 2, "expectations per batch"), (2, 3, "MERGE (date-pruned), quarantine, metrics"),
                    (0, 4, "run for touched months"), (4, 3, "replaceWhere month"), (0, 5, "run"),
                    (5, 3, "train, backtest, register if better")]:
    msg(p, xs, a, b, label, y)
    y += 42
y += 10
p.text("<b>Failure paths</b>", 60, y, 300, 24, color=RED)
for a, b, label in [(3, 1, "crash after data, before log: file reloaded next run"),
                    (2, 2, "MERGE on trip_id: reload creates no duplicates"),
                    (2, 0, "fail-action rule broken: batch stops, nothing written"),
                    (5, 0, "model worse than baseline: champion alias stays")]:
    y += 38
    msg(p, xs, a, b, label, y, RED)
pages.append(p)

# ---------- 6. Use cases ----------
p = Page("uc", "6 Use cases", 1300, 660)
p.title("Use cases")
an = p.person("Analyst", 80, 160)
de = p.person("Data engineer", 80, 420)
ops = p.person("Dispatch", 1150, 160)
mle = p.person("ML engineer", 1150, 420)
p.group("Taxi lakehouse", 300, 90, 700, 540, OURS)
uc = {}
for i, (k, label) in enumerate([("kpi", "Explore trips and revenue"), ("live", "Watch live zone demand"),
                                ("load", "Load a new month"), ("dq", "Review data quality"), ("fc", "Plan with next-week forecast"),
                                ("train", "Retrain and promote model"), ("grant", "Grant access by group"), ("replay", "Reprocess safely")]):
    uc[k] = p.add("ellipse;whiteSpace=wrap;html=1;fillColor=#E7F5FF;strokeColor=#1971C2;fontSize=12;", label,
                  420 + (i % 2) * 260, 130 + (i // 2) * 120, 220, 56)
for k in ("kpi", "dq"):
    p.line(an, uc[k])
for k in ("load", "dq", "grant", "replay"):
    p.line(de, uc[k])
for k in ("live", "fc"):
    p.line(ops, uc[k])
p.line(mle, uc["train"])
pages.append(p)

# ---------- 7. Modules ----------
p = Page("mod", "7 Modules", 1300, 640)
p.title("Modules", "lakehouse/ package; arrows are imports")
m = {}
for k, label, x, y, c in [("bronze", "bronze.py", 100, 130, BRONZE), ("silver", "silver.py", 400, 130, SILVER),
                          ("gold", "gold.py", 700, 130, GOLD), ("stream", "stream.py", 1000, 130, OURS),
                          ("exp", "expectations.py", 400, 300, OURS), ("config", "config.py<br>local / UC names", 550, 460, INFRA),
                          ("session", "session.py", 850, 460, INFRA), ("producer", "producer.py", 1000, 300, OURS),
                          ("forecast", "ml/forecast.py", 700, 300, OURS), ("dlt", "pipelines/declarative.py", 100, 300, OURS)]:
    m[k] = p.box(label, x, y, 170, 56, c)
for a_, b_ in [("bronze", "config"), ("silver", "exp"), ("silver", "config"), ("gold", "config"), ("stream", "config"),
               ("exp", "config"), ("forecast", "config"), ("producer", "config"), ("dlt", "silver"), ("dlt", "bronze"),
               ("bronze", "session"), ("silver", "session"), ("gold", "session"), ("stream", "session")]:
    p.arrow(m[a_], m[b_], "")
pages.append(p)

# ---------- 8. Data model ----------
p = Page("erd", "8 Data model", 1500, 700)
p.title("Data model (main tables)")
p.table("bronze.fhvhv", ["source columns, canonical types", "_rescued_data (json)", "_source_file", "_ingested_at"], 40, 100, color=BRONZE)
p.table("bronze._file_log", ["path, size (exactly once)", "rows, at"], 40, 320, color=BRONZE)
p.table("silver.trips", ["trip_id (hash) MERGE key", "service, pickup_ts, dropoff_ts", "pu_zone, do_zone", "miles, duration_s",
                         "fare, tips, tolls, total, driver_pay", "pickup_date, pickup_hour (cluster)"], 340, 100, color=SILVER)
p.table("gold.zone_hour_demand", ["pickup_date, pickup_hour", "pu_zone, borough, zone_name", "service", "trips, revenue, avg_fare, tip_rate"], 660, 100, color=GOLD)
p.table("gold.demand_forecast", ["zone, ts, kind", "trips, forecast, seasonal_naive", "model_version"], 660, 340, color=GOLD)
p.table("quality.trips_quarantine", ["silver columns", "_failed_rules array", "_quarantined_at"], 340, 400, color=RED)
p.table("quality.expectation_metrics", ["dataset, batch_id", "rule, action", "rows, failed, at"], 980, 100, color=RED)
p.table("gold.live_zone_demand", ["window_start, window_end", "pu_zone (MERGE key with window)", "trips, fares, last_produced_at"], 980, 330, color=GOLD)
pages.append(p)

# ---------- 9. State machines ----------
p = Page("st", "9 State machines", 1400, 600)
p.title("State machines", "A landed file, and a model version in the registry")
s0 = p.dot(40, 165)
la = p.state("landed", 90, 150)
lo = p.state("in file log (bronze)", 300, 150, BRONZE)
me = p.state("merged into silver", 520, 150, SILVER)
gd = p.state("in gold (month rebuilt)", 740, 150, GOLD)
rl = p.state("reloaded (crash recovery)", 300, 260, RED)
p.arrow(s0, la, "")
p.arrow(la, lo, "ingest")
p.arrow(lo, me, "stream batch")
p.arrow(me, gd, "gold run")
p.arrow(la, rl, "crash before log", color=RED)
p.arrow(rl, me, "MERGE absorbs duplicates", color=RED)
t0 = p.dot(40, 445)
tr = p.state("trained, logged", 90, 430)
rg = p.state("registered version", 320, 430)
ch = p.state("champion alias", 560, 380, DATA)
kp = p.state("kept as challenger", 560, 490)
p.arrow(t0, tr, "")
p.arrow(tr, rg, "")
p.arrow(rg, ch, "WAPE < baseline")
p.arrow(rg, kp, "not better")
p.arrow(ch, kp, "newer version wins", dashed=True)
pages.append(p)

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text('<mxfile host="generate_diagrams.py">' + "".join(pg.xml() for pg in pages) + "</mxfile>\n", encoding="utf-8")
print(f"{OUT}: {len(pages)} pages")
