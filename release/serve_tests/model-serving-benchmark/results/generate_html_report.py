#!/usr/bin/env python3
"""
Generates an interactive, self-contained HTML visual report for the Ray Serve Model Serving Benchmark.
Aesthetic & structure modeled after modern benchmark dashboards:
- Clean Vanilla CSS with automatic Dark/Light mode
- Summary KPI Cards
- Interactive Plotly.js charts (Phase 2 CPU percentiles, transit breakdown, Phase 3 GPU throughput & latency curves)
- Client-side sortable data tables for trials and concurrency sweeps
- Zero external data dependencies: strictly uses this repository's verified benchmark data.
"""

import json
import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_TRIALS_PATH = REPO_ROOT / "results" / "raw_trials.json"
REPORT_OUTPUT_PATH = REPO_ROOT / "results" / "report.html"
DOCS_OUTPUT_PATH = REPO_ROOT / "docs" / "report.html"

def load_data():
    with open(RAW_TRIALS_PATH, "r", encoding="utf-8") as f:
        data = json.load(f)
    return data

def build_html_report():
    data = load_data()
    meta = data["benchmark_metadata"]
    trials = data["trials"]

    # Phase 2 Aggregate Stats
    direct_trials = [t for t in trials if t["target_key"] == "direct"]
    python_trials = [t for t in trials if t["target_key"] == "ray_python"]
    haproxy_trials = [t for t in trials if t["target_key"] == "ray_haproxy"]

    def median_of(lst, key):
        vals = sorted([x[key] for x in lst])
        n = len(vals)
        return vals[n // 2] if n % 2 == 1 else (vals[n // 2 - 1] + vals[n // 2]) / 2.0

    p2_stats = {
        "direct": {
            "p50": median_of(direct_trials, "p50_ms"),
            "p90": median_of(direct_trials, "p90_ms"),
            "p95": median_of(direct_trials, "p95_ms"),
            "p99": median_of(direct_trials, "p99_ms"),
            "booster": median_of(direct_trials, "pure_booster_predict_p50_ms"),
            "server_total": median_of(direct_trials, "server_total_p50_ms"),
            "transit": median_of(direct_trials, "network_transit_p50_ms"),
        },
        "python_proxy": {
            "p50": median_of(python_trials, "p50_ms"),
            "p90": median_of(python_trials, "p90_ms"),
            "p95": median_of(python_trials, "p95_ms"),
            "p99": median_of(python_trials, "p99_ms"),
            "booster": median_of(python_trials, "pure_booster_predict_p50_ms"),
            "server_total": median_of(python_trials, "server_total_p50_ms"),
            "transit": median_of(python_trials, "network_transit_p50_ms"),
        },
        "haproxy": {
            "p50": median_of(haproxy_trials, "p50_ms"),
            "p90": median_of(haproxy_trials, "p90_ms"),
            "p95": median_of(haproxy_trials, "p95_ms"),
            "p99": median_of(haproxy_trials, "p99_ms"),
            "booster": median_of(haproxy_trials, "pure_booster_predict_p50_ms"),
            "server_total": median_of(haproxy_trials, "server_total_p50_ms"),
            "transit": median_of(haproxy_trials, "network_transit_p50_ms"),
        }
    }

    # Phase 3 GPU Embedding Data (strictly from repo's results/phase3-gpu-embeddings-report.md)
    gpu_concurrency = [1, 4, 8, 16, 32, 64]
    gpu_direct_tps = [93.60, 350.18, 715.72, 1266.70, 2271.48, 1826.88]
    gpu_direct_p50 = [10.41, 11.09, 10.70, 12.06, 11.75, 32.15]
    gpu_direct_p95 = [10.87, 11.96, 11.80, 14.04, 17.76, 46.57]
    gpu_direct_p99 = [11.25, 12.68, 13.40, 17.31, 111.65, 138.18]

    gpu_ray_tps = [85.62, 309.59, 563.44, 951.83, 1671.63, 1664.16]
    gpu_ray_p50 = [10.93, 12.17, 13.40, 15.89, 16.92, 34.63]
    gpu_ray_p95 = [13.57, 15.34, 17.54, 21.75, 28.41, 58.38]
    gpu_ray_p99 = [15.75, 17.70, 21.22, 26.18, 37.50, 69.04]

    html_content = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Ray Serve Model Serving Benchmark Report</title>
  <style>
    :root {{
      --bg: #ffffff;
      --fg: #1c2530;
      --mut: #66727f;
      --line: #e3e8ee;
      --card: #f6f8fa;
      --acc: #2f6fb3;
      --pass: #0e8a16;
      --fail: #d73a4a;
      --warn: #e36209;
    }}
    @media (prefers-color-scheme: dark) {{
      :root {{
        --bg: #14181d;
        --fg: #e6ebf0;
        --mut: #98a4b0;
        --line: #2a323b;
        --card: #1b2127;
        --acc: #6fa8e0;
        --pass: #34d058;
        --fail: #f85149;
        --warn: #f0883e;
      }}
    }}
    body {{
      margin: 0;
      background: var(--bg);
      color: var(--fg);
      font: 15px/1.5 system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }}
    header {{
      padding: 32px 32px 12px;
      border-bottom: 1px solid var(--line);
    }}
    header h1 {{
      margin: 0 0 6px;
      font-size: 26px;
      font-weight: 700;
    }}
    .subtitle {{
      color: var(--mut);
      font-size: 15px;
      margin: 0;
    }}
    nav {{
      position: sticky;
      top: 0;
      background: var(--bg);
      border-bottom: 1px solid var(--line);
      padding: 10px 32px;
      z-index: 50;
      display: flex;
      flex-wrap: wrap;
      gap: 8px 24px;
    }}
    nav a {{
      color: var(--acc);
      text-decoration: none;
      font-size: 14px;
      font-weight: 500;
    }}
    nav a:hover {{
      text-decoration: underline;
    }}
    main {{
      max-width: 1200px;
      margin: 0 auto;
      padding: 0 32px 80px;
    }}
    section {{
      padding-top: 36px;
    }}
    h2 {{
      border-bottom: 1px solid var(--line);
      padding-bottom: 8px;
      font-size: 20px;
      margin-bottom: 16px;
    }}
    h3 {{
      margin: 24px 0 10px;
      font-size: 16px;
    }}
    .intro, .muted {{
      color: var(--mut);
    }}
    .cards {{
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(210px, 1fr));
      gap: 14px;
      margin: 20px 0;
    }}
    .card {{
      background: var(--card);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 14px 16px;
    }}
    .ct {{
      font-size: 12px;
      color: var(--mut);
      text-transform: uppercase;
      letter-spacing: 0.5px;
      font-weight: 600;
    }}
    .cv {{
      font-size: 22px;
      font-weight: 700;
      margin: 4px 0;
      color: var(--fg);
    }}
    .cs {{
      font-size: 12px;
      color: var(--mut);
    }}
    .badge {{
      display: inline-block;
      padding: 2px 8px;
      border-radius: 12px;
      font-size: 11px;
      font-weight: 600;
    }}
    .badge-pass {{ background: rgba(14, 138, 22, 0.15); color: var(--pass); }}
    .badge-fail {{ background: rgba(215, 58, 74, 0.15); color: var(--fail); }}
    .badge-neutral {{ background: var(--card); color: var(--mut); border: 1px solid var(--line); }}
    .note {{
      background: rgba(227, 98, 9, 0.08);
      color: var(--fg);
      border-left: 4px solid var(--warn);
      border-radius: 0 6px 6px 0;
      padding: 12px 16px;
      margin: 16px 0;
      font-size: 14px;
    }}
    .note-info {{
      background: rgba(47, 111, 179, 0.08);
      border-left-color: var(--acc);
    }}
    .tw {{
      overflow-x: auto;
      margin: 14px 0;
      border: 1px solid var(--line);
      border-radius: 8px;
    }}
    table {{
      border-collapse: collapse;
      font-size: 13px;
      width: 100%;
    }}
    th, td {{
      border-bottom: 1px solid var(--line);
      padding: 8px 12px;
      text-align: left;
      white-space: nowrap;
    }}
    th {{
      background: var(--card);
      font-weight: 600;
      color: var(--mut);
    }}
    tr:last-child td {{
      border-bottom: none;
    }}
    .sortable th {{
      cursor: pointer;
      user-select: none;
    }}
    .sortable th:hover {{
      color: var(--acc);
    }}
    .fig {{
      margin: 20px 0;
      min-height: 420px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: var(--card);
      padding: 8px;
    }}
    pre {{
      background: var(--card);
      padding: 12px;
      border-radius: 6px;
      border: 1px solid var(--line);
      overflow-x: auto;
      font-size: 13px;
    }}
    @media (max-width: 640px) {{
      main, header, nav {{
        padding-left: 16px;
        padding-right: 16px;
      }}
    }}
  </style>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
</head>
<body>

<header>
  <h1>Ray Serve Model Serving Benchmark</h1>
  <p class="subtitle">Empirical performance, proxy routing overhead, and dynamic micro-batching evaluation on AWS EKS</p>
</header>

<nav>
  <a href="#overview">Overview &amp; KPIs</a>
  <a href="#phase2-cpu">Phase 2: CPU Tabular</a>
  <a href="#phase3-gpu">Phase 3: GPU Batching</a>
  <a href="#trials-table">CPU Trials Data</a>
  <a href="#concurrency-table">GPU Concurrency Data</a>
  <a href="#environment">Environment Parity</a>
  <a href="https://github.com/ray-project/ray" target="_blank">GitHub Repo &rarr;</a>
</nav>

<main>

  <section id="overview">
    <h2>Executive Summary &amp; KPI Cards</h2>
    <div class="cards">
      <div class="card">
        <div class="ct">CPU Routing Overhead (p50)</div>
        <div class="cv">+0.301 ms</div>
        <div class="cs">Worker HAProxy vs Direct (<span class="badge badge-pass">&le; 3.0 ms GATE PASS</span>)</div>
      </div>
      <div class="card">
        <div class="ct">CPU Relative Delta</div>
        <div class="cv">+30.9%</div>
        <div class="cs">On sub-ms baseline (<span class="badge badge-fail">&le; 10% GATE FAIL</span>)</div>
      </div>
      <div class="card">
        <div class="ct">Worker HAProxy Tail Cut</div>
        <div class="cv">&gt; 5 ms</div>
        <div class="cs">Cuts p99 tail vs Head Python Proxy</div>
      </div>
      <div class="card">
        <div class="ct">GPU Dynamic Batching</div>
        <div class="cv">19.5&times;</div>
        <div class="cs">Ray Serve scaling on NVIDIA L4 (C=1 to 32)</div>
      </div>
      <div class="card">
        <div class="ct">Ray Serve Peak Goodput</div>
        <div class="cv">1,672 emb/s</div>
        <div class="cs">73.6% of Direct Serving (2,271 emb/s)</div>
      </div>
      <div class="card">
        <div class="ct">Overall Error Rate</div>
        <div class="cv">0.00%</div>
        <div class="cs">Across 22,508 requests in randomized matrix</div>
      </div>
    </div>

    <div class="note note-info">
      <strong>Core Architectural Takeaway:</strong> Bypassing the Ray head-node via worker-colocated HAProxy (port 30000) eliminates Python event-loop serialization and cuts p99 tail latency from ~15 ms to 2.59 ms. While an added ~300 µs represents a +30.9% relative increase on sub-millisecond CPU tabular inference (~0.5 ms compute), it is under 1.5% of total request time for workloads taking &gt; 20 ms (embeddings, LLMs, vision).
    </div>
  </section>

  <section id="phase2-cpu">
    <h2>Phase 2: CPU Tabular Inference (XGBoost on c6i.2xlarge)</h2>
    <p class="intro">
      Evaluates an open-source XGBoost Binary Classifier (50 numeric features, 100 trees, depth 6) across 15 randomized trials (5 per architecture, 22,508 total requests) at 50 req/s on matched AWS c6i.2xlarge hardware in a single Availability Zone (us-east-1d).
    </p>

    <div class="fig" id="fig-cpu-percentiles"></div>
    <div class="fig" id="fig-cpu-transit"></div>

    <div class="note">
      <strong>The Statistical Paradox:</strong> Direct Serving on bare Linux sockets achieves a sub-millisecond baseline (p50 = 0.973 ms). Ray Serve Worker HAProxy adds only <strong>+0.301 ms</strong> [Bootstrap 95% CI: +0.154 ms, +0.445 ms], easily passing the absolute platform gate (&le; 3.0 ms). However, because the baseline is so small, 301 µs mathematically constitutes a +30.9% relative increase.
    </div>
  </section>

  <section id="phase3-gpu">
    <h2>Phase 3: GPU Dynamic Micro-Batching (all-MiniLM-L6-v2 on NVIDIA L4)</h2>
    <p class="intro">
      Evaluates dynamic micro-batching on an NVIDIA L4 24GB Tensor Core GPU (AWS g6.xlarge) using Hugging Face <code>sentence-transformers/all-MiniLM-L6-v2</code> (FP16) across closed-loop client concurrencies from C=1 to C=64.
    </p>

    <div class="fig" id="fig-gpu-throughput"></div>
    <div class="fig" id="fig-gpu-latency"></div>

    <div class="note">
      <strong>Critical Engineering Finding &mdash; Event Loop Decoupling:</strong> Synchronously invoking PyTorch tokenization and CUDA operations locks Python's single-threaded event loop, starving network socket draining and causing p99 tail latency to blow past 110 ms at C=32. Offloading model execution via <code>asyncio.to_thread</code> is mandatory for both custom servers and Ray Serve deployments.
    </div>
  </section>

  <section id="trials-table">
    <h2>Phase 2: Individual Trial Measurements (15 Independent Trials)</h2>
    <p class="intro">Click any column header to sort the table dynamically.</p>
    <div class="tw">
      <table class="sortable">
        <thead>
          <tr>
            <th>Architecture</th>
            <th>Trial #</th>
            <th>Total Reqs</th>
            <th>Goodput (req/s)</th>
            <th>p50 (ms)</th>
            <th>p90 (ms)</th>
            <th>p95 (ms)</th>
            <th>p99 (ms)</th>
            <th>Max (ms)</th>
            <th>Network Transit p50 (ms)</th>
          </tr>
        </thead>
        <tbody>
"""

    for t in trials:
        html_content += f"""          <tr>
            <td><strong>{t['architecture']}</strong></td>
            <td>{t['trial_number']}</td>
            <td>{t['total_requests']:,}</td>
            <td>{t['goodput_rps']:.2f}</td>
            <td>{t['p50_ms']:.3f}</td>
            <td>{t['p90_ms']:.3f}</td>
            <td>{t['p95_ms']:.3f}</td>
            <td>{t['p99_ms']:.3f}</td>
            <td>{t['max_ms']:.2f}</td>
            <td>{t['network_transit_p50_ms']:.3f}</td>
          </tr>
"""

    html_content += """        </tbody>
      </table>
    </div>
  </section>

  <section id="concurrency-table">
    <h2>Phase 3: GPU Concurrency Sweep Data (C = 1 to 64)</h2>
    <p class="intro">Dynamic micro-batching sweep results on NVIDIA L4 (max_batch_size=32, batch_wait_timeout=5ms).</p>
    <div class="tw">
      <table class="sortable">
        <thead>
          <tr>
            <th>Concurrency (C)</th>
            <th>Architecture</th>
            <th>Throughput (emb/s)</th>
            <th>p50 (ms)</th>
            <th>p95 (ms)</th>
            <th>p99 (ms)</th>
            <th>Failure Rate</th>
          </tr>
        </thead>
        <tbody>
"""

    for i, c in enumerate(gpu_concurrency):
        html_content += f"""          <tr>
            <td><strong>C = {c}</strong></td>
            <td>Direct Serving (Async Queue)</td>
            <td>{gpu_direct_tps[i]:.2f}</td>
            <td>{gpu_direct_p50[i]:.2f}</td>
            <td>{gpu_direct_p95[i]:.2f}</td>
            <td>{gpu_direct_p99[i]:.2f}</td>
            <td>0.00%</td>
          </tr>
          <tr>
            <td><strong>C = {c}</strong></td>
            <td>Ray Serve (@serve.batch)</td>
            <td>{gpu_ray_tps[i]:.2f}</td>
            <td>{gpu_ray_p50[i]:.2f}</td>
            <td>{gpu_ray_p95[i]:.2f}</td>
            <td>{gpu_ray_p99[i]:.2f}</td>
            <td>0.00%</td>
          </tr>
"""

    html_content += f"""        </tbody>
      </table>
    </div>
  </section>

  <section id="environment">
    <h2>Environment &amp; Hardware Parity Standards</h2>
    <div class="tw">
      <table>
        <thead>
          <tr>
            <th>Parameter</th>
            <th>CPU Tabular Benchmark (Phase 2)</th>
            <th>GPU Embeddings Benchmark (Phase 3)</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td><strong>Cloud &amp; Orchestrator</strong></td>
            <td>AWS EKS (Kubernetes 1.30)</td>
            <td>AWS EKS (Kubernetes 1.30)</td>
          </tr>
          <tr>
            <td><strong>Availability Zone</strong></td>
            <td><code>us-east-1d</code> (Strict single-AZ co-location)</td>
            <td><code>us-east-1d</code> (Strict single-AZ co-location)</td>
          </tr>
          <tr>
            <td><strong>EC2 Instance Type</strong></td>
            <td><code>c6i.2xlarge</code> (Intel Xeon 8375C @ 2.90GHz)</td>
            <td><code>g6.xlarge</code> (NVIDIA L4 24GB Tensor Core GPU)</td>
          </tr>
          <tr>
            <td><strong>Replica Sizing</strong></td>
            <td>1 vCPU, 2 GiB RAM, <code>OMP_NUM_THREADS=1</code></td>
            <td>1 GPU, 2 vCPUs, 8 GiB RAM (Limits: 4 vCPU, 12 GiB)</td>
          </tr>
          <tr>
            <td><strong>Framework Versions</strong></td>
            <td>Ray 2.55.1, KubeRay v1.4.2, XGBoost 2.1.1, k6 v0.54.0</td>
            <td>Ray 2.55.1, PyTorch 2.2.0-cuda12.1, Sentence-Transformers</td>
          </tr>
        </tbody>
      </table>
    </div>
  </section>

</main>

<script>
  // Table Sorting Logic
  document.querySelectorAll('table.sortable').forEach(table => {{
    table.querySelectorAll('th').forEach((th, idx) => {{
      th.onclick = () => {{
        const tbody = table.tBodies[0];
        const rows = Array.from(tbody.rows);
        const dir = th.dataset.dir === 'asc' ? 'desc' : 'asc';
        th.dataset.dir = dir;
        
        rows.sort((a, b) => {{
          const cellA = a.cells[idx].textContent.replace(/[, %]/g, '').trim();
          const cellB = b.cells[idx].textContent.replace(/[, %]/g, '').trim();
          const numA = parseFloat(cellA);
          const numB = parseFloat(cellB);
          if (!isNaN(numA) && !isNaN(numB)) {{
            return dir === 'asc' ? numA - numB : numB - numA;
          }}
          return dir === 'asc' ? cellA.localeCompare(cellB) : cellB.localeCompare(cellA);
        }});
        
        rows.forEach(r => tbody.appendChild(r));
      }};
    }});
  }});

  // Plotly Theme Detection
  const isDark = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches;
  const fontColor = isDark ? '#e6ebf0' : '#1c2530';
  const gridColor = isDark ? '#2a323b' : '#e3e8ee';
  const bgColor = isDark ? '#1b2127' : '#f6f8fa';

  // Chart 1: CPU Percentiles
  const traceDirect = {{
    x: ['p50', 'p90', 'p95', 'p99'],
    y: [{p2_stats['direct']['p50']}, {p2_stats['direct']['p90']}, {p2_stats['direct']['p95']}, {p2_stats['direct']['p99']}],
    name: 'Direct Serving (Uvicorn)',
    type: 'bar',
    marker: {{ color: '#2b8a3e' }}
  }};
  const tracePython = {{
    x: ['p50', 'p90', 'p95', 'p99'],
    y: [{p2_stats['python_proxy']['p50']}, {p2_stats['python_proxy']['p90']}, {p2_stats['python_proxy']['p95']}, {p2_stats['python_proxy']['p99']}],
    name: 'Ray Serve (Head Python Proxy)',
    type: 'bar',
    marker: {{ color: '#e03131' }}
  }};
  const traceHAProxy = {{
    x: ['p50', 'p90', 'p95', 'p99'],
    y: [{p2_stats['haproxy']['p50']}, {p2_stats['haproxy']['p90']}, {p2_stats['haproxy']['p95']}, {p2_stats['haproxy']['p99']}],
    name: 'Ray Serve (Worker HAProxy :30000)',
    type: 'bar',
    marker: {{ color: '#1971c2' }}
  }};

  Plotly.newPlot('fig-cpu-percentiles', [traceDirect, tracePython, traceHAProxy], {{
    title: {{ text: 'Phase 2: CPU Latency Percentiles (XGBoost @ 50 RPS)', font: {{ color: fontColor }} }},
    barmode: 'group',
    paper_bgcolor: 'transparent',
    plot_bgcolor: 'transparent',
    font: {{ color: fontColor }},
    yaxis: {{ title: 'Latency (ms)', gridcolor: gridColor }},
    xaxis: {{ gridcolor: gridColor }},
    legend: {{ orientation: 'h', y: 1.15 }}
  }}, {{ responsive: true }});

  // Chart 2: Per-Hop Transit Breakdown
  const traceBooster = {{
    x: ['Direct Serving', 'Ray Python Proxy', 'Ray Worker HAProxy'],
    y: [{p2_stats['direct']['booster']}, {p2_stats['python_proxy']['booster']}, {p2_stats['haproxy']['booster']}],
    name: 'Pure Booster Predict',
    type: 'bar',
    marker: {{ color: '#0ca678' }}
  }};
  const traceJSON = {{
    x: ['Direct Serving', 'Ray Python Proxy', 'Ray Worker HAProxy'],
    y: [
      {p2_stats['direct']['server_total'] - p2_stats['direct']['booster']},
      {p2_stats['python_proxy']['server_total'] - p2_stats['python_proxy']['booster']},
      {p2_stats['haproxy']['server_total'] - p2_stats['haproxy']['booster']}
    ],
    name: 'JSON Serialization (orjson)',
    type: 'bar',
    marker: {{ color: '#f59f00' }}
  }};
  const traceTransit = {{
    x: ['Direct Serving', 'Ray Python Proxy', 'Ray Worker HAProxy'],
    y: [{p2_stats['direct']['transit']}, {p2_stats['python_proxy']['transit']}, {p2_stats['haproxy']['transit']}],
    name: 'Network, Socket & Proxy Transit',
    type: 'bar',
    marker: {{ color: '#339af0' }}
  }};

  Plotly.newPlot('fig-cpu-transit', [traceBooster, traceJSON, traceTransit], {{
    title: {{ text: 'Phase 2: Hop-by-Hop Transit & Serialization Breakdown (Median ms)', font: {{ color: fontColor }} }},
    barmode: 'stack',
    paper_bgcolor: 'transparent',
    plot_bgcolor: 'transparent',
    font: {{ color: fontColor }},
    yaxis: {{ title: 'Duration (ms)', gridcolor: gridColor }},
    xaxis: {{ gridcolor: gridColor }},
    legend: {{ orientation: 'h', y: 1.15 }}
  }}, {{ responsive: true }});

  // Chart 3: GPU Throughput Scaling
  const traceGpuDirectTps = {{
    x: {gpu_concurrency},
    y: {gpu_direct_tps},
    name: 'Direct Serving (Async Queue)',
    mode: 'lines+markers',
    line: {{ color: '#2b8a3e', width: 3 }},
    marker: {{ size: 8 }}
  }};
  const traceGpuRayTps = {{
    x: {gpu_concurrency},
    y: {gpu_ray_tps},
    name: 'Ray Serve (@serve.batch + HAProxy :30000)',
    mode: 'lines+markers',
    line: {{ color: '#1971c2', width: 3 }},
    marker: {{ size: 8 }}
  }};

  Plotly.newPlot('fig-gpu-throughput', [traceGpuDirectTps, traceGpuRayTps], {{
    title: {{ text: 'Phase 3: GPU Throughput Scaling vs. Concurrency (NVIDIA L4)', font: {{ color: fontColor }} }},
    paper_bgcolor: 'transparent',
    plot_bgcolor: 'transparent',
    font: {{ color: fontColor }},
    xaxis: {{ title: 'Client Concurrency (C)', gridcolor: gridColor }},
    yaxis: {{ title: 'Throughput (embeddings/sec)', gridcolor: gridColor }},
    legend: {{ orientation: 'h', y: 1.15 }}
  }}, {{ responsive: true }});

  // Chart 4: GPU Latency Curves
  const traceGpuDirectP95 = {{
    x: {gpu_concurrency},
    y: {gpu_direct_p95},
    name: 'Direct Serving (p95)',
    mode: 'lines+markers',
    line: {{ color: '#51cf66', width: 2, dash: 'dot' }}
  }};
  const traceGpuRayP95 = {{
    x: {gpu_concurrency},
    y: {gpu_ray_p95},
    name: 'Ray Serve (p95)',
    mode: 'lines+markers',
    line: {{ color: '#4dabf7', width: 2, dash: 'dot' }}
  }};
  const traceGpuDirectP99 = {{
    x: {gpu_concurrency},
    y: {gpu_direct_p99},
    name: 'Direct Serving (p99)',
    mode: 'lines+markers',
    line: {{ color: '#e03131', width: 2 }}
  }};
  const traceGpuRayP99 = {{
    x: {gpu_concurrency},
    y: {gpu_ray_p99},
    name: 'Ray Serve (p99)',
    mode: 'lines+markers',
    line: {{ color: '#1864ab', width: 2 }}
  }};

  Plotly.newPlot('fig-gpu-latency', [traceGpuDirectP95, traceGpuRayP95, traceGpuDirectP99, traceGpuRayP99], {{
    title: {{ text: 'Phase 3: GPU Latency Scaling (p95 & p99 Tail Latency)', font: {{ color: fontColor }} }},
    paper_bgcolor: 'transparent',
    plot_bgcolor: 'transparent',
    font: {{ color: fontColor }},
    xaxis: {{ title: 'Client Concurrency (C)', gridcolor: gridColor }},
    yaxis: {{ title: 'Latency (ms)', gridcolor: gridColor }},
    legend: {{ orientation: 'h', y: 1.15 }}
  }}, {{ responsive: true }});
</script>

</body>
</html>
"""

    # Write both to results/report.html and docs/report.html
    REPORT_OUTPUT_PATH.write_text(html_content, encoding="utf-8")
    DOCS_OUTPUT_PATH.write_text(html_content, encoding="utf-8")
    print(f"Generated visual report at: {REPORT_OUTPUT_PATH}")
    print(f"Copied visual report to: {DOCS_OUTPUT_PATH}")

if __name__ == "__main__":
    build_html_report()
