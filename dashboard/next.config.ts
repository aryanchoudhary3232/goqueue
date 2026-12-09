import type { NextConfig } from "next";

// Static export: `npm run build` writes plain files to out/, which goqueued
// serves with DASHBOARD_DIR=dashboard/out.
const nextConfig: NextConfig = {
  output: "export",
  images: { unoptimized: true },
};

export default nextConfig;
