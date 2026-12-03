import type { Metadata } from "next";
import { connection } from "next/server";
import "./globals.css";

export const metadata: Metadata = {
  title: "ESL Management System",
  description: "Správa elektronických cenovek pro obchodní řetězce",
};

export default async function RootLayout({ children }: { children: React.ReactNode }) {
  // 8A-2B-12A: CSP s nonce (src/middleware.ts) vyžaduje vykreslení na požadavek — jen tak Next.js doplní nonce
  // do svých skriptů. Staticky předvykreslená stránka by nonce neměla a prohlížeč by její skripty zablokoval.
  await connection();
  return (
    <html lang="cs">
      <body className="min-h-screen text-gray-900">{children}</body>
    </html>
  );
}
