import { html } from "./vendor/htm-preact.js";

// JavaScript Date needs a representable second for the calendar and time zone.
export function apiTime(value) {
  const leapSecond = /:60(?=\.\d+Z$)/.test(value);
  const timestamp = Date.parse(leapSecond ? value.replace(":60.", ":59.") : value);
  return { timestamp, leapSecond };
}

export function LocalTime({ value }) {
  const { timestamp, leapSecond } = apiTime(value);
  const time = new Date(timestamp);
  const label = leapSecond
    ? new Intl.DateTimeFormat(undefined, { dateStyle: "short", timeStyle: "medium" })
      .formatToParts(time)
      .map(part => part.type === "second" ? new Intl.NumberFormat().format(60) : part.value)
      .join("")
    : time.toLocaleString();
  return html`<time dateTime=${value} title=${value}>${label}</time>`;
}
