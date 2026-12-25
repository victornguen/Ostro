import { cva, type VariantProps } from "class-variance-authority";
import type { ComponentProps } from "react";
import { cn } from "./cn";

const variants = cva(
  "inline-flex cursor-pointer items-center justify-center gap-2 rounded-[3px] border font-semibold text-sm transition-[color,background-color,border-color] duration-150 disabled:cursor-default disabled:opacity-60 [&_svg]:size-3.5",
  {
    variants: {
      variant: {
        default: "h-8 border-rule-2 bg-sheet px-3 text-ink hover:border-ink-3 active:bg-ground",
        primary: "h-8 border-action bg-action px-3 text-action-ink hover:border-action-hover hover:bg-action-hover",
        danger: "h-8 border-rule-2 bg-sheet px-3 text-fail-ink hover:border-fail active:bg-ground",
        // An icon on the top bar.
        shell:
          "size-8 border-transparent bg-transparent text-shell-ink-2 hover:bg-shell-hover hover:text-shell-ink [&_svg]:size-4",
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
}: ComponentProps<"button"> & VariantProps<typeof variants>) {
  return <button type={type} className={cn(variants({ variant }), className)} {...props} />;
}
