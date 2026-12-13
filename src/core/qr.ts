import { createRequire } from "node:module";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";

interface QRMatrixLike {
  addData(data: string): void;
  make(): void;
  getModuleCount(): number;
  isDark(row: number, col: number): boolean;
}

type QRCodeCtor = new (typeNumber: number, errorCorrectLevel: number) => QRMatrixLike;

function loadQRModules(): { QRCode: QRCodeCtor; ErrorCorrectLevel: { L: number; M: number } } {
  const req = createRequire(import.meta.url);
  const candidates = [
    "qrcode-terminal/vendor/QRCode/index.js",
    fileURLToPath(new URL("../../../pa-imgateway/app/node_modules/qrcode-terminal/vendor/QRCode/index.js", import.meta.url)),
    fileURLToPath(new URL("../../../pa-app/node_modules/qrcode-terminal/vendor/QRCode/index.js", import.meta.url)),
  ];
  for (const modPath of candidates) {
    if (modPath.startsWith("/") && !existsSync(modPath)) continue;
    try {
      const QRCode = req(modPath) as QRCodeCtor;
      const errPath = modPath.replace(/index\.js$/, "QRErrorCorrectLevel.js");
      const ErrorCorrectLevel = req(errPath) as { L: number; M: number };
      return { QRCode, ErrorCorrectLevel };
    } catch {
      // try next candidate
    }
  }
  throw new Error("找不到 qrcode-terminal 模块，请在仓库根目录或 pa-app 安装依赖。");
}

/** Computes a standard ISO/IEC 18004 QR boolean matrix (Error Correction Level L). */
export function qrMatrix(text: string): boolean[][] {
  const { QRCode, ErrorCorrectLevel } = loadQRModules();
  const qr = new QRCode(-1, ErrorCorrectLevel.L);
  qr.addData(text);
  qr.make();
  const count = qr.getModuleCount();
  const rows: boolean[][] = [];
  for (let r = 0; r < count; r++) {
    const row: boolean[] = [];
    for (let c = 0; c < count; c++) row.push(qr.isDark(r, c));
    rows.push(row);
  }
  return rows;
}

/** Renders a razor-sharp, self-contained inline SVG QR code (no external CDN, zero-trust). */
export function qrSvg(text: string, margin = 4): string {
  const matrix = qrMatrix(text);
  const count = matrix.length;
  const size = count + margin * 2;
  const parts: string[] = [];
  for (let r = 0; r < count; r++) {
    for (let c = 0; c < count; c++) {
      if (matrix[r][c]) parts.push(`M${c + margin},${r + margin}h1v1h-1z`);
    }
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${size} ${size}" shape-rendering="crispEdges" role="img" aria-label="PA 手机配对二维码"><rect width="${size}" height="${size}" fill="#FFFFFF"/><path fill="#15161E" d="${parts.join("")}"/></svg>`;
}

/** Renders a compact UTF-8 half-block QR code for terminal output. */
export function qrTerminal(text: string, margin = 2): string {
  const matrix = qrMatrix(text);
  const count = matrix.length;
  const size = count + margin * 2;
  const dark = (r: number, c: number) => {
    const mr = r - margin;
    const mc = c - margin;
    return mr >= 0 && mr < count && mc >= 0 && mc < count && matrix[mr][mc];
  };
  const lines: string[] = [];
  for (let r = 0; r < size; r += 2) {
    let line = "";
    for (let c = 0; c < size; c++) {
      const top = dark(r, c);
      const bot = r + 1 < size ? dark(r + 1, c) : false;
      line += top && bot ? "█" : top ? "▀" : bot ? "▄" : " ";
    }
    lines.push(line);
  }
  return lines.join("\n");
}
