import { useMemo } from "react";
import {
  Background,
  BackgroundVariant,
  Controls,
  Handle,
  MarkerType,
  Position,
  ReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { StatusBadge } from "@/components/status-badge";

export interface DagTask {
  key: string;
  type: string;
  dependsOn: string[];
  status?: string;
  meta?: string;
}

type TaskNodeData = {
  taskKey: string;
  taskType: string;
  status?: string;
  meta?: string;
  highlight: boolean;
  onSelect?: (key: string) => void;
};

type TaskFlowNode = Node<TaskNodeData, "task">;

function TaskNode({ data }: NodeProps<TaskFlowNode>) {
  const status = data.status;
  const border =
    status === "RUNNING"
      ? "border-sky-600"
      : status === "FAILED" || status === "TIMED_OUT"
        ? "border-red-600"
        : status === "COMPLETED"
          ? "border-emerald-600"
          : status === "CANCELLED" || status === "SKIPPED"
            ? "border-border"
            : "border-amber-600";
  const body = (
    <>
      <span className="flex items-center justify-between gap-2">
        <span className="truncate font-mono text-xs font-semibold">{data.taskKey}</span>
        {status ? <StatusBadge status={status} /> : null}
      </span>
      <span className="mt-1 block truncate text-xs text-muted-foreground">{data.taskType}</span>
      {data.meta ? <span className="mt-0.5 block truncate text-[11px] text-muted-foreground">{data.meta}</span> : null}
    </>
  );
  return (
    <div
      className={
        "w-[210px] rounded-md border-2 bg-card " + border + (data.highlight ? " ring-2 ring-ring ring-offset-1" : "")
      }
    >
      <Handle type="target" position={Position.Left} className="!size-1.5 !border-0 !bg-muted-foreground" />
      {data.onSelect ? (
        <button
          type="button"
          aria-pressed={data.highlight}
          onClick={() => data.onSelect?.(data.taskKey)}
          className="block w-full rounded-md px-3 py-2 text-left focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
        >
          {body}
        </button>
      ) : (
        <div className="block w-full px-3 py-2 text-left">{body}</div>
      )}
      <Handle type="source" position={Position.Right} className="!size-1.5 !border-0 !bg-muted-foreground" />
    </div>
  );
}

const nodeTypes = { task: TaskNode };

// DagView renders the task graph left-to-right. Depth is the longest path from
// a root task so dependencies always sit in earlier columns.
export function DagView({
  tasks,
  selectedKey,
  onSelect,
  height = 360,
}: {
  tasks: DagTask[];
  selectedKey?: string;
  onSelect?: (key: string) => void;
  height?: number;
}) {
  const { nodes, edges } = useMemo(() => {
    const byKey = new Map(tasks.map((t) => [t.key, t]));
    const depthMemo = new Map<string, number>();
    const visiting = new Set<string>();
    const depthOf = (key: string): number => {
      const cached = depthMemo.get(key);
      if (cached !== undefined) return cached;
      if (visiting.has(key)) return 0;
      visiting.add(key);
      const t = byKey.get(key);
      let depth = 0;
      for (const dep of t?.dependsOn ?? []) {
        if (byKey.has(dep)) depth = Math.max(depth, depthOf(dep) + 1);
      }
      visiting.delete(key);
      depthMemo.set(key, depth);
      return depth;
    };
    const columns = new Map<number, string[]>();
    for (const t of [...tasks].sort((a, b) => a.key.localeCompare(b.key))) {
      const d = depthOf(t.key);
      const col = columns.get(d) ?? [];
      col.push(t.key);
      columns.set(d, col);
    }
    const n: TaskFlowNode[] = tasks.map((t) => {
      const d = depthOf(t.key);
      const idx = columns.get(d)?.indexOf(t.key) ?? 0;
      const count = columns.get(d)?.length ?? 1;
      const y = (idx - (count - 1) / 2) * 112;
      return {
        id: t.key,
        type: "task",
        position: { x: d * 270, y },
        data: { taskKey: t.key, taskType: t.type, status: t.status, meta: t.meta, highlight: selectedKey === t.key, onSelect },
        draggable: false,
        connectable: false,
        selectable: false,
      };
    });
    const e: Edge[] = [];
    for (const t of tasks) {
      for (const dep of t.dependsOn ?? []) {
        if (!byKey.has(dep)) continue;
        e.push({
          id: dep + "->" + t.key,
          source: dep,
          target: t.key,
          type: "smoothstep",
          markerEnd: { type: MarkerType.ArrowClosed, width: 14, height: 14, color: "#8a8378" },
          style: { stroke: "#8a8378", strokeWidth: 1.5 },
        });
      }
    }
    return { nodes: n, edges: e };
  }, [tasks, selectedKey, onSelect]);

  if (tasks.length === 0) {
    return <p className="text-sm text-muted-foreground">No tasks in this definition.</p>;
  }

  return (
    <div style={{ height }} className="overflow-hidden rounded-lg border border-border bg-paper">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        fitViewOptions={{ padding: 0.2, maxZoom: 1 }}
        minZoom={0.25}
        maxZoom={1.5}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
        nodesFocusable={false}
        panOnScroll
        zoomOnScroll={false}
        zoomOnPinch
        proOptions={{ hideAttribution: true }}
      >
        <Background variant={BackgroundVariant.Dots} gap={20} size={1} color="#d8d2c6" />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
