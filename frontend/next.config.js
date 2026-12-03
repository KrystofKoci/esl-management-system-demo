/** @type {import('next').NextConfig} */
const nextConfig = {
  reactStrictMode: true,
  // DEPLOY-2: `next build` vytvoří .next/standalone (minimální Node server pro
  // production image). `next dev` tím není nijak ovlivněn.
  output: "standalone",
};

module.exports = nextConfig;
