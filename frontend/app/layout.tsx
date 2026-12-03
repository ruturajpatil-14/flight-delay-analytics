import type { Metadata } from "next";
import "@fontsource-variable/newsreader";
import "@fontsource-variable/plus-jakarta-sans";
import "./globals.css";

export const metadata: Metadata = {
  title: "Flight Delay Analytics",
  description: "Explore U.S. airline operating performance, routes, airports and delay causes using Bureau of Transportation Statistics data.",
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
