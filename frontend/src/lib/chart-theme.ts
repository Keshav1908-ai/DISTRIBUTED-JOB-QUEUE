import { useTheme } from "./theme";

// Chart colours, resolved per theme (SVG attributes can't rely on CSS vars
// everywhere). Categorical slots are assigned in fixed order and validated
// with the dataviz validator on these exact surfaces:
//   light  #257de0,#f47230,#00b894 on #ffffff  -> all hard checks pass
//          (orange/aqua < 3:1 contrast: every chart has a legend + table view)
//   dark   #338ced,#e76624,#00a888 on #1b2129  -> all checks pass
// Status colours are never used for series.

export interface ChartTheme {
  surface: string;
  ink: string;
  ink2: string;
  grid: string;
  axis: string;
  series: [string, string, string];
  reference: string;
}

const LIGHT: ChartTheme = {
  surface: "#ffffff",
  ink: "#16202a",
  ink2: "#56616c",
  grid: "#e7eaee",
  axis: "#b9c2cc",
  series: ["#257de0", "#f47230", "#00b894"],
  reference: "#56616c",
};

const DARK: ChartTheme = {
  surface: "#1b2129",
  ink: "#e4e8ec",
  ink2: "#98a2ad",
  grid: "#2b333c",
  axis: "#3b4550",
  series: ["#338ced", "#e76624", "#00a888"],
  reference: "#98a2ad",
};

export function useChartTheme(): ChartTheme {
  return useTheme().resolved === "dark" ? DARK : LIGHT;
}
