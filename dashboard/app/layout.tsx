import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "goqueue dashboard",
  description: "Live view of a Postgres-backed job queue",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
