import { useState } from "react";
import { Check, Copy } from "@/components/icons";
import { Button } from "@/components/ui/button";
import { prettyJSON } from "@/lib/utils";

export function JsonBlock({ value, label, maxHeight = "max-h-96", defaultOpen = true }: { value: unknown; label?: string; maxHeight?: string; defaultOpen?: boolean }) {
  const [copied, setCopied] = useState(false);
  const text = prettyJSON(value);
  const empty = text === "" || text === "null";
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    } catch {
      setCopied(false);
    }
  };
  return (
    <div className="overflow-hidden rounded-md border border-border bg-paper">
      <div className="flex items-center justify-between gap-2 border-b border-border px-3 py-1.5">
        <span className="label-caps">{label ?? "JSON"}</span>
        <div className="flex items-center gap-1">
          {!empty ? (
            <Button variant="ghost" size="sm" onClick={copy} aria-label={copied ? "Copied" : "Copy JSON"}>
              {copied ? <Check aria-hidden="true" /> : <Copy aria-hidden="true" />}
              {copied ? "Copied" : "Copy"}
            </Button>
          ) : null}
        </div>
      </div>
      {empty ? (
        <p className="px-3 py-3 text-sm text-muted-foreground">No data recorded.</p>
      ) : defaultOpen ? (
        <pre className={"overflow-auto px-3 py-2 font-mono text-xs leading-relaxed " + maxHeight}>{text}</pre>
      ) : (
        <details>
          <summary className="px-3 py-2 text-sm text-muted-foreground">Show JSON</summary>
          <pre className={"overflow-auto px-3 py-2 font-mono text-xs leading-relaxed " + maxHeight}>{text}</pre>
        </details>
      )}
    </div>
  );
}
