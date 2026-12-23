import { useState, useEffect } from "react";
import {
  ChevronLeft,
  ChevronRight,
  ArrowUpRight,
  SlidersHorizontal,
  Radio,
  Layers,
  Activity,
  ScanLine,
  History,
} from "lucide-react";

type Data = Record<string, any>;
type Props = {
  initialDay?: string;
  revision?: number;
  inspect?: (day: string) => void;
  ready?: (r: boolean) => void;
  call: (p: string, body?: unknown, signal?: AbortSignal) => Promise<any>;
  model: string;
  models: Data[];
  setModel: (m: string) => void;
  go: (p: string) => void;
  page: string;
  role: string;
  tasks: Data[];
  refresh: () => Promise<boolean>;
};
const fmt = (v: number | null, d = 2) =>
  v == null
    ? "—"
    : v.toLocaleString("en-US", {
        minimumFractionDigits: d,
        maximumFractionDigits: d,
      });
const signed = (v: number | null, d = 2) =>
  v == null ? "—" : (v > 0 ? "+" : "") + fmt(v, d);
const tone = (s: string) =>
  s === "高压力" ? "#d34d3d" : s === "低压力" ? "#098674" : "#cb8420";
const basis = (m: Data) =>
  m.reduction === "grouped" ? "分组" : m.reduction === "pca95" ? "PCA" : "原始";
const name = (m: Data) => (m.method === "hmm" ? "HMM" : "GMM");
function useData(call: Props["call"], path: string) {
  const [record, set] = useState<{ path: string; data?: Data; error?: string }>(
    { path: "" },
  );
  useEffect(() => {
    if (!path) return;
    const c = new AbortController();
    call(path, undefined, c.signal)
      .then((data) => {
        if (!c.signal.aborted) set({ path, data });
      })
      .catch((error) => {
        if (!c.signal.aborted) set({ path, error: String(error) });
      });
    return () => c.abort();
  }, [path, call]);
  return record.path === path ? record : { path };
}

function Trace({ data }: { data: number[] }) {
  const min = Math.min(...data),
    max = Math.max(...data);
  return (
    <svg viewBox="0 0 104 30" width="104" height="30" aria-hidden="true">
      <polyline
        fill="none"
        stroke={data.at(-1)! >= data[0] ? "#0c8776" : "#d75b49"}
        strokeWidth="1.6"
        strokeLinejoin="round"
        points={data
          .map((v, i) =>
            [
              (i * 103) / (data.length - 1 || 1),
              27 - ((v - min) * 24) / (max - min || 1),
            ].join(","),
          )
          .join(" ")}
      />
    </svg>
  );
}

type Point = [string, number, string, number, number];
function RegimeChart({
  data,
  pick,
}: {
  data: Point[];
  pick: (day: string) => void;
}) {
  const [span, range] = useState(120),
    [cursor, hover] = useState<number | null>(null);
  const pts = data.slice(-span),
    values = pts.map((p) => p[4]),
    lo = Math.min(...values),
    hi = Math.max(...values);
  const x = (i: number) => (i * 800) / (pts.length - 1 || 1),
    y = (p: Point) => 159 - ((p[4] - lo) * 143) / (hi - lo || 1);
  const line = pts.map((p, i) => (i ? "L" : "M") + x(i) + " " + y(p)).join(" ");
  const i = Math.min(cursor ?? pts.length - 1, pts.length - 1),
    p = pts[i];
  const index = (event: React.MouseEvent<SVGSVGElement>) =>
    Math.max(
      0,
      Math.min(
        pts.length - 1,
        Math.round(
          ((event.clientX - event.currentTarget.getBoundingClientRect().left) /
            event.currentTarget.getBoundingClientRect().width) *
            (pts.length - 1),
        ),
      ),
    );
  return (
    <section className="ms-card trend">
      <div className="ms-row">
        <h2>市场状态轨迹</h2>
        <div className="segments">
          {[60, 120, 260].map((n) => (
            <button key={n} aria-pressed={n === span} onClick={() => range(n)}>
              {n} 期
            </button>
          ))}
        </div>
      </div>
      <div className="ms-key">
        <span>标普 500</span>
        <b>{fmt(p[4])}</b>
        <span>{p[0]}</span>
        <span style={{ color: tone(p[2]) }}>{p[2]}</span>
        <span>高压概率 {fmt(p[1] * 100, 2)}%</span>
      </div>
      <div className="plot">
        <svg
          role="img"
          aria-label="标普500收盘价曲线、冲击标记和状态带，点击选定日期"
          viewBox="0 0 800 203"
          preserveAspectRatio="none"
          onMouseMove={(e) => hover(index(e))}
          onMouseLeave={() => hover(null)}
          onClick={(e) => pick(pts[index(e)][0])}
        >
          <defs>
            <linearGradient id="tint" x2="0" y2="1">
              <stop stopColor="#17ac95" stopOpacity=".28" />
              <stop offset="1" stopColor="#17ac95" stopOpacity=".01" />
            </linearGradient>
          </defs>
          {[16, 64, 112, 159].map((v) => (
            <path
              key={v}
              d={"M0 " + v + "H800"}
              stroke="#dfe7e7"
              strokeDasharray="4 5"
            />
          ))}
          <path d={line + " L800 170 H0 Z"} fill="url(#tint)" />
          <path
            d={line}
            fill="none"
            stroke="#087e72"
            strokeWidth="2.25"
            vectorEffect="non-scaling-stroke"
          />
          {pts.map((v, j) => (
            <g key={j}>
              <rect
                x={x(j) - 400 / pts.length}
                width={800 / Math.max(pts.length - 1, 1) + 0.6}
                y={187}
                height={10}
                fill={tone(v[2])}
                opacity=".85"
              />
              {v[3] >= 2 && (
                <path
                  d={"M" + x(j) + " " + (y(v) - 7) + "l-4 -7h8z"}
                  fill="#dc573e"
                />
              )}
            </g>
          ))}
          <path
            d={"M" + x(i) + " 0V198"}
            stroke="#597570"
            strokeDasharray="3 3"
          />
          <circle
            cx={x(i)}
            cy={y(p)}
            r="4"
            fill="#087e72"
            stroke="white"
            strokeWidth="2"
          />
        </svg>
        <div className="axis">
          {[0, 1, 2, 3].map((k) => (
            <span key={k}>{fmt(hi - ((hi - lo) * k) / 3, 0)}</span>
          ))}
        </div>
      </div>
      <div className="ms-dates">
        {[0, 0.25, 0.5, 0.75, 1].map((f) => (
          <span key={f}>
            {pts[Math.round((pts.length - 1) * f)][0].slice(5)}
          </span>
        ))}
      </div>
      <div className="legend">
        {["低压力", "中等压力", "高压力"].map((s) => (
          <span key={s}>
            <i style={{ background: tone(s) }} />
            {s}
          </span>
        ))}
        <span>▼ 同期多组冲击</span>
      </div>
    </section>
  );
}

function Matrix({ r }: { r: Data }) {
  const [selected, select] = useState("");
  return (
    <section className="ms-card matrix">
      <div className="ms-row">
        <h2>跨资产热力图</h2>
        <small>点击资产核对原始观测 · 涨跌幅 % / 利率 bp</small>
      </div>
      <div className="ms-scroll">
        <table>
          <thead>
            <tr>
              {[
                "资产",
                "观测日",
                "收盘 / 收益率",
                "近 50 期",
                "1 期",
                "2 期",
                "5 期",
                "20 期",
                "60 期",
              ].map((k) => (
                <th key={k}>{k}</th>
              ))}
            </tr>
          </thead>
          {r.quotes.map((q: Data) => (
            <tbody key={q.series}>
              <tr onClick={() => select(selected === q.series ? "" : q.series)}>
                <td>
                  <button aria-expanded={selected === q.series}>
                    <ChevronRight size={14} />
                    {q.name}
                    {q.shock && <em>异动</em>}
                  </button>
                </td>
                <td>
                  {q.observed.slice(5)}
                  {!q.fresh && <em>沿用</em>}
                </td>
                <td>
                  {fmt(q.value)}
                  {q.unit === "bp" ? "%" : ""}
                </td>
                <td>
                  <Trace data={q.history} />
                </td>
                {q.changes.map((c: number | null, j: number) => (
                  <td key={j}>
                    <span
                      className="heat"
                      style={{
                        background:
                          c == null
                            ? "transparent"
                            : "rgba(" +
                              (c >= 0 ? "22,155,126," : "224,91,66,") +
                              (0.045 +
                                Math.min(
                                  0.29,
                                  Math.abs(c) / (q.unit === "bp" ? 65 : 18),
                                )) +
                              ")",
                        color:
                          c == null
                            ? "#82908e"
                            : c >= 0
                              ? "#036958"
                              : "#b53f30",
                      }}
                    >
                      {signed(c)}
                    </span>
                  </td>
                ))}
              </tr>
              {selected === q.series && (
                <tr>
                  <td colSpan={9}>
                    <div className="ms-source">
                      <strong>
                        {q.group} · {q.observed} 观测 → {q.available} 可用
                      </strong>
                      　5 / 20 期波动比 {fmt(q.volRatio)}　
                      {q.drawdown != null &&
                        "距 60 期高点 " + fmt(q.drawdown) + "%"}
                      　两期{q.unit === "bp" ? "绝对变化 99%" : "左尾 1%"}阈值{" "}
                      {fmt(q.tail)} {q.unit}
                      <br />
                      {q.source} · 第 {q.line} 行<br />
                      <code>{q.trace}</code>
                    </div>
                  </td>
                </tr>
              )}
            </tbody>
          ))}
        </table>
      </div>
    </section>
  );
}

function Explanation({ r }: { r: Data }) {
  const e = r.explain;
  const max = Math.max(...e.impact.map((x: Data) => Math.abs(x.delta)), 0.01);
  return (
    <section className="ms-card explain">
      <h2>状态解释</h2>
      <p>
        {r.state} 相对 {e.other} · 对数赔率
      </p>
      <div className="odds">
        <div>
          历史先验<b>{signed(e.prior)}</b>
        </div>
        <span>+</span>
        <div>
          当期观测<b>{signed(e.observations)}</b>
        </div>
        <span>=</span>
        <div>
          综合证据<b>{signed(e.prior + e.observations)}</b>
        </div>
      </div>
      <h3>资产组敏感性</h3>
      {e.impact.map((x: Data) => (
        <div className="factor" key={x.group}>
          {x.group}
          <div>
            <i
              style={{
                background: x.delta < 0 ? "#e17b5e" : "#0f9c87",
                width: (Math.abs(x.delta) / max) * 50 + "%",
                left:
                  x.delta < 0
                    ? 50 - (Math.abs(x.delta) / max) * 50 + "%"
                    : "50%",
              }}
            />
          </div>
          <b>{signed(x.delta, 3)}</b>
        </div>
      ))}
      <small>
        保持先验不变，将一组特征替换为训练均值。正值表示该组提高当前状态概率，单位为百分点。
      </small>
    </section>
  );
}

function Calendar({ r, call }: { r: Data; call: Props["call"] }) {
  const { data, error } = useData(
    call,
    "/calendar/" + r.dataset + "?day=" + r.day,
  );
  const [q, search] = useState(""),
    [only, filter] = useState(true);
  const items =
    data?.items?.filter(
      (v: Data) => (!only || v.gap != null) && v.title.includes(q),
    ) ?? [];
  return (
    <>
      <section className="ms-card">
        <h2>利率与跨市场背景</h2>
        <div className="ms-grid">
          {Object.entries(r.context).map(([name, v]: [string, any]) => (
            <div key={name}>
              {name}
              <b>{fmt(v.value)}</b>
              <small>
                {v.observed} · 5 期 {signed(v.change)}
                {name.includes("收益率") ? " bp" : "%"}
              </small>
            </div>
          ))}
          {r.slope != null && (
            <div>
              中国国债 10Y − 1Y<b>{fmt(r.slope)} bp</b>
              <small>同一观测日</small>
            </div>
          )}
        </div>
      </section>
      <section className="ms-card">
        <div className="ms-row">
          <h2>宏观日历 · 近七天</h2>
          <input
            aria-label="筛选指标"
            placeholder="筛选指标名称"
            value={q}
            onChange={(e) => search(e.target.value)}
          />
          <label>
            <input
              type="checkbox"
              checked={only}
              onChange={(e) => filter(e.target.checked)}
            />{" "}
            仅有可比预期
          </label>
        </div>
        <p>
          事后复盘 ·
          原表时区、预测版本与实际发布时间未核实。原值差只供对照，不进入历史推断。
        </p>
        {error ||
          (!data ? (
            "加载日历…"
          ) : !items.length ? (
            "当前筛选下没有可用发布记录"
          ) : (
            <div className="ms-scroll">
              <table>
                <thead>
                  <tr>
                    {[
                      "指标",
                      "日期",
                      "原始时刻",
                      "前值",
                      "预期",
                      "实际",
                      "实际 − 预期",
                      "原表行",
                    ].map((s) => (
                      <th key={s}>{s}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {items.map((v: Data) => (
                    <tr key={v.id}>
                      <td>{v.title}</td>
                      <td>{v.day}</td>
                      <td>{v.time || "—"}</td>
                      <td>{v.prior ?? "—"}</td>
                      <td>{v.forecast ?? "—"}</td>
                      <td>{v.actual ?? "—"}</td>
                      <td>{signed(v.gap, 3)}</td>
                      <td>{v.source_row}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ))}
      </section>
    </>
  );
}

export function Validation({
  call,
  ds,
  role,
  refresh,
  tasks,
  inspect,
}: Pick<Props, "inspect" | "call" | "role" | "refresh" | "tasks"> & {
  ds: string;
}) {
  const task = tasks.find((t) => t.kind === "walk_forward");
  const [pending, set] = useState(false),
    [err, error] = useState(""),
    [year, choose] = useState("");
  const { data, error: network } = useData(
    call,
    ds ? "/validation/" + ds + "?revision=" + (task?.updated_at || "") : "",
  );
  const working = pending || ["running", "queued"].includes(task?.status);
  const [filter, changeFilter] = useState("all");
  const cases: Data[] =
    data?.confirmation?.cases?.filter(
      (r: Data) =>
        (!year || r.day.startsWith(year)) &&
        (filter === "all" ||
          (filter === "confirmed" && r.groups >= 2 && r.stress) ||
          (filter === "missed" && r.groups < 2 && r.stress) ||
          (filter === "only" && r.groups >= 2 && !r.stress)),
    ) ?? [];
  const check: Data[] =
    (year
      ? data?.confirmation?.years?.[year]
      : data?.confirmation?.aggregate) ?? [];
  const percent = (x: number | null) =>
    x == null ? "—" : fmt(x * 100, 1) + "%";
  const years = Array.from(
    new Set<string>(data?.folds?.map((f: Data) => String(f.year)) ?? []),
  );
  return (
    <section className="ms-card validate">
      <div className="ms-row">
        <h2>年度滚动检验</h2>
        <select
          aria-label="检验年度"
          value={year}
          onChange={(e) => choose(e.target.value)}
        >
          <option value="">全部年度</option>
          {years.map((y) => (
            <option key={y}>{y}</option>
          ))}
        </select>
        <button
          className="lab-button"
          disabled={!ds || working || role === "viewer"}
          onClick={async () => {
            set(true);
            error("");
            try {
              await call("/validation", {});
              await refresh();
            } catch (e) {
              error(String(e));
            } finally {
              set(false);
            }
          }}
        >
          {working ? "滚动训练中…" : "运行历史检验"}
        </button>
      </div>
      {check.length > 0 && (
        <>
          <h3>冲击是否扩散到模型之外？</h3>
          <p>
            用未参与训练的{data!.confirmation.assets.join("、")}
            核对。至少两个市场当期更新且两期收益低于各自历史第 5
            百分位，记作一次外部压力。这里只比较同期信号。
          </p>
          <div className="ms-scroll">
            <table>
              <thead>
                <tr>
                  {[
                    "同一期冲击",
                    "可比快照",
                    "发出信号",
                    "同期印证",
                    "印证率",
                    "外部压力覆盖率",
                  ].map((x) => (
                    <th key={x}>{x}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {check.map((t) => (
                  <tr key={t.groups}>
                    <td>至少 {t.groups} 组</td>
                    <td>{t.rows}</td>
                    <td>{t.signals}</td>
                    <td>
                      {t.hits} / {t.signals}
                    </td>
                    <td>{percent(t.precision)}</td>
                    <td>
                      {percent(t.coverage)} · {t.hits} / {t.stress}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
      {check.length > 0 && (
        <details>
          <summary>核查冲击日期与反例 · {cases.length} 个快照</summary>
          <div className="ms-row">
            <p>以同日两组为界。点日期核对全景页的当日行情和所选模型。</p>
            <select
              value={filter}
              aria-label="冲击分类"
              onChange={(e) => changeFilter(e.target.value)}
            >
              <option value="all">全部信号或外部压力</option>
              <option value="confirmed">同期印证</option>
              <option value="missed">外部承压，未达两组</option>
              <option value="only">两组冲击，外部未印证</option>
            </select>
          </div>
          <div className="ms-scroll case-list">
            <table>
              <thead>
                <tr>
                  <th>决策日</th>
                  <th>异动组数</th>
                  <th>外部压力</th>
                  <th>同期判断</th>
                </tr>
              </thead>
              <tbody>
                {cases.map((c) => (
                  <tr key={c.day}>
                    <td>
                      <button
                        className="case-link"
                        onClick={() => inspect?.(c.day)}
                      >
                        {c.day} ↗
                      </button>
                    </td>
                    <td>{c.groups}</td>
                    <td>{c.stress ? "有" : "无"}</td>
                    <td>
                      {c.groups >= 2
                        ? c.stress
                          ? "同期印证"
                          : "外部未印证"
                        : c.stress
                          ? "未达两组"
                          : "局部冲击"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </details>
      )}
      <h3>前瞻预警实验</h3>
      <p>
        在决策日之后的首个收盘建立基准，观察随后十次收盘是否下跌至少
        5%。预警实验与当前市场状态分别评价。
      </p>
      {(err || network || task?.detail?.error) && (
        <p role="alert">{err || network || task?.detail?.error}</p>
      )}
      {data?.folds && (
        <>
          <div className="ms-scroll">
            <table>
              <thead>
                <tr>
                  {[
                    "目标市场",
                    "特征集",
                    "样本",
                    "平均精度 AP",
                    "Brier ↓",
                    "事件命中",
                    "误报",
                    "提醒",
                    "提前期中位数",
                  ].map((h) => (
                    <th key={h}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {Object.entries(data.prediction).map(
                  ([asset, v]: [string, any]) =>
                    Object.entries(
                      year ? v.years?.[year] || {} : v.aggregate || {},
                    ).map(([k, m]: [string, any]) => (
                      <tr key={asset + k}>
                        <td>{asset}</td>
                        <td>
                          {
                            (
                              {
                                base: "历史频率",
                                price: "价格",
                                multi: "跨资产",
                              } as Data
                            )[k]
                          }
                        </td>
                        <td>{m.rows ?? "—"}</td>
                        <td>{fmt(m.ap, 4)}</td>
                        <td>{fmt(m.brier, 4)}</td>
                        <td>
                          {m.events != null ? m.hits + " / " + m.events : "—"}
                        </td>
                        <td>{m.false ?? "—"}</td>
                        <td>{m.alerts ?? "—"}</td>
                        <td>{m.median_lead ?? "—"}</td>
                      </tr>
                    )),
                )}
              </tbody>
            </table>
          </div>
          <small>
            逻辑回归使用上一年验证阈值，每 100
            个有效决策最多两次提醒。总表跨年连续计算，年度视图独立重置。提前期从基准收盘起计。
          </small>
          {!year &&
            Object.entries(data.prediction).map(([asset, v]: [string, any]) => {
              const deltas = Object.values(
                v.omit_year_ap_delta ?? {},
              ) as number[];
              return deltas.length ? (
                <p key={asset}>
                  {asset} · 逐次剔除一个测试年份后，跨资产相对单市场的 AP 差值为{" "}
                  {signed(Math.min(...deltas), 4)} 至{" "}
                  {signed(Math.max(...deltas), 4)}。
                </p>
              ) : null;
            })}
          <details>
            <summary>查看状态模型稳定性 · {data.folds.length} 次拟合</summary>
            <p>
              低、中、高三列为对应状态下外部市场 20
              期日波动率的中位数，括号内为有效快照数。先在同一天跨市场取中位数，再按状态汇总。
            </p>
            <div className="ms-scroll">
              <table>
                <thead>
                  <tr>
                    {[
                      "测试年",
                      "状态模型",
                      "训练窗口",
                      "训练截止",
                      "收敛",
                      "快照",
                      "高压",
                      "切换",
                      "低",
                      "中",
                      "高",
                    ].map((s) => (
                      <th key={s}>{s}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {data.folds
                    .filter((f: Data) => !year || String(f.year) === year)
                    .map((f: Data) => (
                      <tr key={f.model + f.year + f.lookback}>
                        <td>{f.year}</td>
                        <td>
                          {f.method.toUpperCase()} · {f.basis}
                        </td>
                        <td>{f.lookback ? f.lookback + " 年" : "扩展"}</td>
                        <td>{f.train_end}</td>
                        <td>{f.fit.converged ? "是" : "否"}</td>
                        <td>{f.rows}</td>
                        <td>{f.high}</td>
                        <td>{f.switches}</td>
                        {["低压力", "中等压力", "高压力"].map((level) => {
                          const v = f.volatility?.[level];
                          return (
                            <td key={level}>
                              {v?.rows
                                ? fmt(v.median) + "% (" + v.rows + ")"
                                : "—"}
                            </td>
                          );
                        })}
                      </tr>
                    ))}
                </tbody>
              </table>
            </div>
          </details>
        </>
      )}
    </section>
  );
}

export default function MarketDesk({
  initialDay,
  revision,
  ready,
  call,
  models,
  model,
  setModel,
  page,
  go,
}: Props) {
  const [day, pick] = useState(initialDay ?? ""),
    [window, setWindow] = useState(3),
    [minimum, setMinimum] = useState(2);
  const m =
    models.find((x) => x.id === model && x.converged !== false) ??
    models.find((x) => x.converged !== false);
  const { data: r, error } = useData(
    call,
    m
      ? "/market/" +
          m.id +
          "?minimum=" +
          minimum +
          "&window=" +
          window +
          "&rev=" +
          (revision ?? 0) +
          (day ? "&day=" + day : "")
      : "",
  );
  useEffect(() => {
    if (r?.quotes?.length) ready?.(true);
  }, [ready, r]);
  if (!m)
    return (
      <section className="ms-card">
        <h2>等待首个模型</h2>
        <p>
          导入官方数据并完成训练后，即可按历史日期查看行情、状态与宏观事件。
        </p>
        <button className="lab-button" onClick={() => go("overview")}>
          准备数据与模型
        </button>
      </section>
    );
  const n = r?.quotes?.filter((q: Data) => q.shock).length;
  const g = r?.history?.at(-1)?.[3];
  return (
    <div className="desk">
      <div className="controls">
        <select
          aria-label="全景模型"
          value={m.id}
          onChange={(e) => {
            setModel(e.target.value);
            pick("");
          }}
        >
          {models.map((x) => (
            <option key={x.id} value={x.id} disabled={x.converged === false}>
              {name(x)} · {basis(x)} · {x.id.slice(0, 6)}
            </option>
          ))}
        </select>
        <div className="datebox">
          <button
            aria-label="上一快照"
            disabled={!r?.history?.at(-2)}
            onClick={() => pick(r!.history.at(-2)[0])}
          >
            <ChevronLeft size={16} />
          </button>
          <input
            aria-label="历史决策日"
            type="date"
            min={r?.first}
            max={r?.last}
            value={day || r?.day || ""}
            onChange={(e) => pick(e.target.value)}
          />
          <button
            aria-label="下一快照"
            disabled={!r?.next}
            onClick={() => pick(r!.next)}
          >
            <ChevronRight size={16} />
          </button>
        </div>
        <button onClick={() => pick("2025-04-06")}>
          <History size={15} /> 2025 年 4 月冲击
        </button>
        <button onClick={() => pick("")}>最新快照</button>
      </div>
      {error ? (
        <div className="lab-error" role="alert">
          {error}
        </div>
      ) : !r?.quotes ? (
        <section className="ms-card" role="status">
          正在对齐各市场观测与冻结模型…
        </section>
      ) : (
        <>
          <div className="asof">
            <i /> 重建快照 {r.day} · 观测日后第 2 个自然日 UTC 可用 ·{" "}
            {r.day <= r.trainEnd ? "训练期内" : "训练期外"} ·{" "}
            {r.quotes.filter((q: Data) => q.fresh).length} / 8 项更新
          </div>
          {page === "macro" ? (
            <Calendar r={r} call={call} />
          ) : (
            <>
              <div className="ms-grid metrics">
                <div>
                  <span>
                    <Layers />
                    持续状态
                  </span>
                  <b style={{ color: tone(r.state) }}>{r.state}</b>
                  <small>
                    连续 {r.duration} 期 · 始于 {r.since}
                  </small>
                </div>
                <div>
                  <span>
                    <Activity />
                    高压概率
                  </span>
                  <b>
                    {fmt(r.probabilities["高压力"] * 100, 2)}
                    <sub>%</sub>
                  </b>
                  <div className="bar">
                    <i
                      style={{
                        background: tone("高压力"),
                        width: r.probabilities["高压力"] * 100 + "%",
                      }}
                    />
                  </div>
                </div>
                <div>
                  <span>
                    <ScanLine />
                    短期冲击
                  </span>
                  <b style={{ color: n ? "#b84430" : undefined }}>
                    {n}
                    <sub> / 8 项</sub>
                  </b>
                  <small>两期变化 · 历史极端 1%</small>
                </div>
                <div>
                  <span>
                    <Radio />
                    当期波及范围
                  </span>
                  <b>
                    {g}
                    <sub> / 7 组</sub>
                  </b>
                  <small>美股两项合并计数</small>
                </div>
              </div>
              <div className="canvas">
                <RegimeChart data={r.history} pick={pick} />
                <section className="ms-card signals">
                  <div className="ms-row">
                    <h2>冲击时间线</h2>
                    <SlidersHorizontal size={16} />
                  </div>
                  <div className="limits">
                    <select
                      aria-label="确认窗口"
                      value={window}
                      onChange={(e) => setWindow(+e.target.value)}
                    >
                      {[1, 2, 3, 5, 10].map((n) => (
                        <option value={n} key={n}>
                          {n} 期内
                        </option>
                      ))}
                    </select>
                    <select
                      aria-label="跨组门槛"
                      value={minimum}
                      onChange={(e) => setMinimum(+e.target.value)}
                    >
                      {[2, 3, 4, 5, 6, 7].map((n) => (
                        <option value={n} key={n}>
                          至少 {n} 组
                        </option>
                      ))}
                    </select>
                  </div>
                  {g >= minimum && (
                    <div className="signal-now">
                      当期 {g} 组异动 ·{" "}
                      {Array.from(
                        new Set(
                          r.quotes
                            .filter((q: Data) => q.shock)
                            .map((q: Data) => q.group),
                        ),
                      ).join("、")}
                    </div>
                  )}
                  <div className="feed">
                    {r.events.length ? (
                      r.events.map((v: Data) => (
                        <button key={v.day} onClick={() => pick(v.day)}>
                          <i
                            style={{
                              background:
                                v.action === "跨市场确认"
                                  ? "#d9533c"
                                  : v.action === "局部冲击"
                                    ? "#d79237"
                                    : "#199782",
                            }}
                          />
                          <span>
                            <b>{v.action}</b>
                            <small>
                              {v.groups.join(" · ") || "窗口内异常已消退"}
                            </small>
                          </span>
                          <time>{v.day.slice(2)}</time>
                        </button>
                      ))
                    ) : (
                      <p>尚无触发记录</p>
                    )}
                  </div>
                </section>
              </div>
              <Matrix r={r} />
              <div className="canvas">
                <Explanation r={r} />
                <section className="ms-card">
                  <h2>状态分布</h2>
                  {Object.entries(r.probabilities).map(
                    ([k, v]: [string, any]) => (
                      <div key={k} className="prob">
                        {k}
                        <strong>{fmt(100 * v)}%</strong>
                        <div className="bar">
                          <i
                            style={{
                              background: tone(k),
                              width: v * 100 + "%",
                            }}
                          />
                        </div>
                      </div>
                    ),
                  )}
                  <p>
                    当前观测与训练所得的各类状态的匹配概率。冲击时间线独立计算，允许先于持续状态变动。
                  </p>
                  <button
                    className="lab-button secondary"
                    onClick={() => go("macro")}
                  >
                    查看同期宏观环境 <ArrowUpRight size={16} />
                  </button>
                </section>
              </div>
            </>
          )}
        </>
      )}
    </div>
  );
}
