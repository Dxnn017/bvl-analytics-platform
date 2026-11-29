import { createContext, useContext } from "react";

// Tokens de gráficos por tema. Las clases y resultados usan la paleta validada (format.js),
// que pasa en ambas superficies con codificación secundaria (glifo + forma + texto).
export const TEMAS = {
  oscuro: {
    grid: "#22305a", axis: "#33427a", muted: "#7584a8", gap: "#3d4d80", barMuted: "#2c3a6b",
    price: "#60a5fa", line2: "#a5b4d4", monto: "#5b7bc4", vol: "#a78bfa", freq: "#2dd4bf",
    barNeutral: "#64748b", ink: "#e8edf8", ink2: "#a3b0cf", surface: "#141d3b",
    cursorFill: "rgba(96,165,250,.10)", ring: "#e8edf8",
    // Paleta categórica validada (orden fijo; en dispersión solo los 3 primeros) y par divergente.
    cat: ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"],
    pos: "#338ced", neg: "#eb6263", mid: "#4b5675",
  },
  claro: {
    grid: "#e8edf5", axis: "#cbd5e1", muted: "#94a3b8", gap: "#cbd5e1", barMuted: "#d5ddea",
    price: "#2563eb", line2: "#64748b", monto: "#93a8d6", vol: "#7c3aed", freq: "#0d9488",
    barNeutral: "#94a3b8", ink: "#0f172a", ink2: "#475569", surface: "#ffffff",
    cursorFill: "rgba(37,99,235,.07)", ring: "#0f172a",
    cat: ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"],
    pos: "#257de0", neg: "#ec4647", mid: "#c9d0dc",
  },
};

export const TemaContext = createContext(TEMAS.oscuro);
export const useT = () => useContext(TemaContext);
