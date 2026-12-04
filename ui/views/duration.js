const units = [
  ["y", 31_536_000_000],
  ["w", 604_800_000],
  ["d", 86_400_000],
  ["h", 3_600_000],
  ["m", 60_000],
  ["s", 1_000],
  ["ms", 1],
];

export function parseDuration(input) {
  if (input === "0") return 0;
  if (!input) return null;

  let total = 0;
  let previous = -1;
  while (input) {
    const component = /^([0-9]+)([a-zA-Z]+)/.exec(input);
    if (!component) return null;
    const index = units.findIndex(([unit]) => unit === component[2]);
    if (index <= previous) return null;
    total += Number(component[1]) * units[index][1];
    input = input.slice(component[0].length);
    previous = index;
  }
  return total;
}

export function formatDuration(milliseconds) {
  if (milliseconds === 0) return "0s";
  let result = "";
  for (const [unit, size] of units) {
    const count = Math.floor(milliseconds / size);
    if (count > 0) result += `${count}${unit}`;
    milliseconds %= size;
  }
  return result;
}

export function calculateEnd(start, duration) {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(duration) || duration <= 0) return null;
  const end = new Date(start + duration);
  const year = end.getUTCFullYear();
  return year >= 0 && year <= 9999 ? end.getTime() : null;
}
