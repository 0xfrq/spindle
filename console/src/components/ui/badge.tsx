import * as React from "react";
import { cva, type VariantProps } from "class-variance-authority";
import { cn } from "@/lib/utils";

const badgeVariants = cva(
  "inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[11px] font-medium leading-none",
  {
    variants: {
      tone: {
        neutral: "border-border bg-secondary text-secondary-foreground",
        ok: "border-emerald-300 bg-emerald-50 text-emerald-800",
        warn: "border-amber-300 bg-amber-50 text-amber-900",
        bad: "border-red-300 bg-red-50 text-red-800",
        info: "border-sky-300 bg-sky-50 text-sky-900",
        muted: "border-border bg-muted text-muted-foreground",
      },
    },
    defaultVariants: { tone: "neutral" },
  },
);

export interface BadgeProps extends React.HTMLAttributes<HTMLSpanElement>, VariantProps<typeof badgeVariants> {}

export function Badge({ className, tone, ...props }: BadgeProps) {
  return <span className={cn(badgeVariants({ tone }), className)} {...props} />;
}
