/** @type {import('tailwindcss').Config} */
module.exports = {
  content: ["./src/**/*.{js,ts,jsx,tsx,mdx}"],
  theme: {
    extend: {
      colors: {
        brand: {
          50: "#eef4ff",
          500: "#3b5bdb",
          600: "#2f4bc0",
          700: "#25399a",
        },
      },
    },
  },
  plugins: [],
};
