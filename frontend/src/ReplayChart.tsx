import {
  ResponsiveContainer,
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ReferenceLine,
} from "recharts";
export default function ReplayChart({
  chartRows,
  threshold,
}: {
  chartRows: Record<string, unknown>[];
  threshold: number;
}) {
  return (
    <ResponsiveContainer width="100%" height={290}>
      <LineChart data={chartRows}>
        <CartesianGrid strokeDasharray="3 3" stroke="#e4e8ee" />
        <XAxis dataKey="day" minTickGap={80} />
        <YAxis domain={[0, 1]} tickFormatter={(v) => `${v * 100}%`} />
        <Tooltip />
        <ReferenceLine y={threshold} stroke="#d18c4c" strokeDasharray="4 4" />
        <Line
          dataKey="high_pressure_probability"
          name="高压力状态概率"
          connectNulls={false}
          stroke="#5d63bb"
          dot={false}
        />
      </LineChart>
    </ResponsiveContainer>
  );
}
