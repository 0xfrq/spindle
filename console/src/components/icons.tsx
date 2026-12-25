import type { SVGProps } from "react";

// Hand-written inline icons. Spindle uses a small, purposeful set instead of a
// UI icon font: a spindle whorl mark plus chevrons, close, check and copy.

type IconProps = SVGProps<SVGSVGElement>;

const base = (props: IconProps): IconProps => ({
  width: 16,
  height: 16,
  viewBox: "0 0 16 16",
  fill: "none",
  stroke: "currentColor",
  strokeWidth: 1.5,
  strokeLinecap: "round" as const,
  strokeLinejoin: "round" as const,
  "aria-hidden": true,
  ...props,
});

export const SpindleMark = ({ className, ...props }: IconProps) => (
  <svg viewBox="0 0 24 24" width={24} height={24} fill="none" aria-hidden="true" className={className} {...props}>
    <circle cx="12" cy="12" r="8.5" stroke="currentColor" strokeWidth="2" />
    <path d="M12 3.5v17M3.5 12h17M6 6l12 12M18 6L6 18" stroke="currentColor" strokeWidth="1.2" opacity="0.55" />
    <circle cx="12" cy="12" r="2.4" fill="currentColor" />
  </svg>
);

export const ChevronDown = (props: IconProps) => (
  <svg {...base(props)}>
    <path d="M4 6l4 4 4-4" />
  </svg>
);

export const ChevronRight = (props: IconProps) => (
  <svg {...base(props)}>
    <path d="M6 4l4 4-4 4" />
  </svg>
);

export const Check = (props: IconProps) => (
  <svg {...base(props)}>
    <path d="M3 8.5l3.2 3.2L13 4.8" />
  </svg>
);

export const X = (props: IconProps) => (
  <svg {...base(props)}>
    <path d="M4 4l8 8M12 4l-8 8" />
  </svg>
);

export const Copy = (props: IconProps) => (
  <svg {...base(props)}>
    <rect x="5.5" y="5.5" width="7.5" height="7.5" rx="1" />
    <path d="M3 10.5V4.2c0-.7.5-1.2 1.2-1.2h6.3" />
  </svg>
);

export const Menu = (props: IconProps) => (
  <svg {...base(props)}>
    <path d="M2.5 4.5h11M2.5 8h11M2.5 11.5h11" />
  </svg>
);

export const Refresh = (props: IconProps) => (
  <svg {...base(props)}>
    <path d="M13 8a5 5 0 1 1-1.6-3.7" />
    <path d="M13 2.5v2.6h-2.6" />
  </svg>
);
