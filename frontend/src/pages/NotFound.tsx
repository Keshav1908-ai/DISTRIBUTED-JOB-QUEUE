import { Link } from "react-router";

export function NotFoundPage() {
  return (
    <div className="py-12">
      <h1 className="text-2xl">This page doesn't exist</h1>
      <p className="mt-2 text-ink-2">
        Check the address, or go back to the{" "}
        <Link to="/" className="text-accent hover:underline">
          Overview
        </Link>
        .
      </p>
    </div>
  );
}
