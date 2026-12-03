import { afterEach, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import Asistente from "../components/Asistente";

afterEach(() => { cleanup(); vi.restoreAllMocks(); sessionStorage.clear(); });

it("tras una respuesta se puede seguir preguntando (las burbujas no usan la clase del panel)", async () => {
  Element.prototype.scrollIntoView = () => {};     // jsdom no lo implementa
  let n = 0;
  vi.spyOn(globalThis, "fetch").mockImplementation(async (url) => ({
    ok: true, status: 200,
    json: async () => (String(url).includes("estado") ? { disponible: true } : { respuesta: `**Respuesta ${++n}**`, herramientas: ["riesgo_del_dia"] }),
  }));
  render(<Asistente vista="resumen" nav={{}} />);
  fireEvent.click(await screen.findByTestId("asistente-abrir"));
  for (const [i, q] of ["primera", "segunda"].entries()) {
    fireEvent.change(screen.getByLabelText("Pregunta"), { target: { value: q } });
    fireEvent.click(screen.getByLabelText("Enviar"));
    await screen.findByText(`Respuesta ${i + 1}`);
  }
  expect(screen.getByLabelText("Pregunta")).toBeTruthy();
  const panel = screen.getByRole("dialog");
  expect(panel.querySelectorAll(".asistente").length).toBe(0);           // ninguna burbuja hereda el panel
  expect(panel.querySelectorAll(".msg.bot").length).toBe(2);
  await waitFor(() => expect(JSON.parse(sessionStorage.getItem("asistente")).length).toBe(4));
});
