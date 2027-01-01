import { cva, type VariantProps } from "class-variance-authority";
import type { ComponentProps } from "react";
import { cn } from "./cn";

export const buttonClass = cva(
  [
    "inline-flex cursor-pointer select-none items-center justify-center gap-1.5 rounded-control border",
    "font-medium text-[0.8125rem] [&_svg]:size-3.5 disabled:cursor-default disabled:opacity-60",
    "transition-[color,background-color,border-color,box-shadow,translate] duration-150 ease-(--ease)",
    "not-disabled:not-aria-disabled:active:translate-y-px",
  ],
  {
    variants: {
      variant: {
        default: "h-8 border-rule-2 bg-sheet px-3 text-ink shadow-chip hover:border-edge hover:bg-layer",
        primary: [
          "h-8 border-action bg-action px-3 text-action-ink shadow-chip",
          "hover:border-action-hover hover:bg-action-hover",
        ],
        danger: "h-8 border-rule-2 bg-sheet px-3 text-fail-ink shadow-chip hover:border-fail hover:bg-fail-soft",
        // An icon on the top bar.
        shell: [
          "size-8 border-transparent bg-transparent text-shell-ink-2 [&_svg]:size-4",
          "hover:bg-shell-hover hover:text-shell-ink",
          "data-[state=open]:bg-shell-hover data-[state=open]:text-shell-ink",
        ],
      },
    },
    defaultVariants: { variant: "default" },
  },
);

export function Button({
  className,
  variant,
  type = "button",
  ...props
}: ComponentProps<"button"> & VariantProps<typeof buttonClass>) {
  return <button type={type} className={cn(buttonClass({ variant }), className)} {...props} />;
}
