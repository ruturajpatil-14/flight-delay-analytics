"use client";

import { useEffect, useId, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";
import {
  ArrowDown, ArrowDownUp, ArrowUp, ArrowUpRight, ChevronDown, ChevronLeft, ChevronRight,
  CircleAlert, RotateCw,
} from "lucide-react";
import { count, formatMetric, metricValue, METRICS } from "../lib/data";
import type { FlightTotals, Metric } from "../lib/data";

export function Panel({ title, description, action, className = "", children }: {
  title: string; description?: string; action?: ReactNode; className?: string; children: ReactNode;
}) {
  return (
    <section className={`panel ${className}`}>
      <div className="panel-heading">
        <div>
          <h2>{title}</h2>
          {description && <p>{description}</p>}
        </div>
        {action}
      </div>
      {children}
    </section>
  );
}

export function Explore({ page, children }: { page: string; children: ReactNode }) {
  return <a className="explore-link" href={`#${page}`}>{children}<ArrowUpRight size={15} aria-hidden="true" /></a>;
}

export function Loading({ children = "Loading data…" }: { children?: ReactNode }) {
  return <div className="loading" role="status"><RotateCw size={16} aria-hidden="true" />{children}</div>;
}

export function Feedback({ heading, detail, retry }: { heading: string; detail?: string; retry?: () => void }) {
  return (
    <div className="feedback" role={retry ? "alert" : "status"}>
      <CircleAlert size={22} aria-hidden="true" />
      <strong>{heading}</strong>
      {detail && <p>{detail}</p>}
      {retry && <button className="secondary-button" onClick={retry}>Try again</button>}
    </div>
  );
}

export function MultiSelect({
  label, options, values, onChange, display, empty,
}: {
  label: string; options: readonly string[]; values: readonly string[];
  onChange: (values: string[]) => void;
  display: (value: string) => string; empty: string;
}) {
  const id = useId();
  const wrapper = useRef<HTMLDivElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const [open, setOpen] = useState(false);
  useEffect(() => {
    if (!open) return;
    function clickOutside(event: MouseEvent) {
      if (event.target instanceof Node && !wrapper.current?.contains(event.target)) setOpen(false);
    }
    function dismiss(event: KeyboardEvent) {
      if (event.key === "Escape") {
        setOpen(false);
        trigger.current?.focus();
      }
    }
    document.addEventListener("click", clickOutside);
    document.addEventListener("keydown", dismiss);
    return () => {
      document.removeEventListener("click", clickOutside);
      document.removeEventListener("keydown", dismiss);
    };
  }, [open]);

  const choice = values.length > 1 ? `${values.length} selected` : values[0] ? display(values[0]) : empty;

  return (
    <div className="field multi-field" ref={wrapper}>
      <span id={`${id}-label`} className="field-label">{label}</span>
      <button
        className="control multi-control" ref={trigger}
        type="button" aria-labelledby={`${id}-label ${id}-value`}
        aria-expanded={open} aria-controls={`${id}-options`}
        onClick={() => setOpen(previous => !previous)}
      >
        <span id={`${id}-value`} className="truncate">{choice}</span>
        <ChevronDown size={17} aria-hidden="true" />
      </button>
      {open && (
        <div className="options" id={`${id}-options`} role="group" aria-labelledby={`${id}-label`}>
          <button type="button" className="all-option" onClick={() => { onChange([]); setOpen(false); trigger.current?.focus(); }}>
            {empty}
          </button>
          {options.map(option => (
            <label className="checkbox-option" key={option}>
              <input
                type="checkbox" checked={values.includes(option)}
                onChange={() => onChange(values.includes(option)
                  ? values.filter(value => value !== option)
                  : [...values, option].sort())}
              />
              <span>{display(option)}</span>
            </label>
          ))}
        </div>
      )}
    </div>
  );
}

export function Select<T extends string>({ label, value, options, onChange }: {
  label: string; value: T; options: readonly { value: T; label: string }[]; onChange: (value: T) => void;
}) {
  const id = useId();
  return (
    <div className="field">
      <label htmlFor={id} className="field-label">{label}</label>
      <span className="select-wrap">
        <select id={id} className="control" value={value} onChange={event => onChange(event.target.value as T)}>
          {options.map(option => <option value={option.value} key={option.value}>{option.label}</option>)}
        </select>
        <ChevronDown size={16} aria-hidden="true" />
      </span>
    </div>
  );
}

export function NumberField({ label, value, change }: { label: string; value: number; change: (value: number) => void }) {
  return (
    <label className="field">
      <span className="field-label">{label}</span>
      <input className="control" type="number" min={1} value={value}
        onChange={event => change(Math.max(1, Number.parseInt(event.target.value, 10) || 1))} />
    </label>
  );
}

export function Segmented<T extends string>({ label, value, options, onChange }: {
  label: string; value: T; options: readonly { value: T; label: string }[]; onChange: (value: T) => void;
}) {
  const id = useId();
  return (
    <fieldset className="segment-field">
      <legend className="field-label">{label}</legend>
      <div className="segmented">
        {options.map(option => (
          <label className="segment" key={option.value}>
            <input type="radio" name={id} checked={option.value === value} onChange={() => onChange(option.value)} />
            <span>{option.label}</span>
          </label>
        ))}
      </div>
    </fieldset>
  );
}

export type Column<T> = {
  id: string; label: string; align?: "right";
  value: (row: T) => string | number | null;
  show?: (row: T) => ReactNode;
};

function compare(a: string | number | null, b: string | number | null, descending: boolean) {
  if (a === null) return b === null ? 0 : 1;
  if (b === null) return -1;
  const comparison = typeof a === "number" && typeof b === "number" ? a - b : String(a).localeCompare(String(b));
  return descending ? -comparison : comparison;
}

export function DataTable<T>({ rows, columns, rowKey, label, defaultSort, pageSize = 15 }: {
  rows: readonly T[]; columns: readonly Column<T>[]; rowKey: (row: T) => string; label: string;
  defaultSort?: { id: string; descending: boolean }; pageSize?: number;
}) {
  const [sort, setSort] = useState(defaultSort);
  const [page, setPage] = useState(0);
  const ordered = useMemo(() => {
    const column = columns.find(candidate => candidate.id === sort?.id);
    if (!column || !sort) return rows;
    return [...rows].sort((left, right) => compare(column.value(left), column.value(right), sort.descending));
  }, [rows, columns, sort]);

  const pages = Math.max(1, Math.ceil(ordered.length / pageSize));
  const visiblePage = Math.min(page, pages - 1);
  const start = visiblePage * pageSize;
  const visibleRows = ordered.slice(start, start + pageSize);
  if (!rows.length) return <Feedback heading="No matching results" detail="Try changing your filters." />;

  return (
    <div className="data-table">
      <div className="table-scroll" tabIndex={0} role="region" aria-label={`${label} table`}>
        <table>
          <caption className="sr-only">{label}</caption>
          <thead>
            <tr>
              {columns.map(column => {
                const active = sort?.id === column.id;
                const Icon = active ? sort.descending ? ArrowDown : ArrowUp : ArrowDownUp;
                return (
                  <th key={column.id} scope="col" className={column.align === "right" ? "numeric" : undefined}
                    aria-sort={active ? sort.descending ? "descending" : "ascending" : undefined}>
                    <button type="button" onClick={() => {
                      setSort({ id: column.id, descending: active ? !sort.descending : column.align === "right" });
                      setPage(0);
                    }}>{column.label}<Icon size={13} aria-hidden="true" /></button>
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {visibleRows.map(row => (
              <tr key={rowKey(row)}>
                {columns.map(column => (
                  <td className={column.align === "right" ? "numeric" : undefined} key={column.id}>
                    {column.show ? column.show(row) : column.value(row) ?? "—"}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="table-footer">
        <span aria-live="polite">{count(start + 1)}–{count(start + visibleRows.length)} of {count(rows.length)}</span>
        {pages > 1 && (
          <div className="pagination">
            <button type="button" aria-label="Previous page" disabled={visiblePage === 0} onClick={() => setPage(visiblePage - 1)}>
              <ChevronLeft size={17} aria-hidden="true" />
            </button>
            <span>Page {count(visiblePage + 1)} of {count(pages)}</span>
            <button type="button" aria-label="Next page" disabled={visiblePage === pages - 1} onClick={() => setPage(visiblePage + 1)}>
              <ChevronRight size={17} aria-hidden="true" />
            </button>
          </div>
        )}
      </div>
    </div>
  );
}

export function metricColumn<T extends { totals: FlightTotals }>(metric: Metric): Column<T> {
  return {
    id: metric, label: METRICS[metric].short, align: "right",
    value: row => metricValue(row.totals, metric),
    show: row => formatMetric(metricValue(row.totals, metric), metric),
  };
}

export function countColumn<T extends { totals: FlightTotals }>(id: keyof FlightTotals, label: string): Column<T> {
  return { id, label, align: "right", value: row => row.totals[id], show: row => count(row.totals[id]) };
}

export function scopeOptions(codes: readonly string[], label: string) {
  return [{ value: "", label }, ...codes.map(code => ({ value: code, label: code }))];
}

export function useNearViewport() {
  const container = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);

  useEffect(() => {
    const element = container.current;
    if (!element || visible) return;
    if (!("IntersectionObserver" in window)) {
      setVisible(true);
      return;
    }
    const observer = new IntersectionObserver(entries => {
      if (entries.some(entry => entry.isIntersecting)) setVisible(true);
    }, { rootMargin: "128px" });
    observer.observe(element);
    return () => observer.disconnect();
  }, [visible]);

  return { container, visible };
}
