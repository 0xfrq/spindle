import { Link } from "react-router-dom";
import { Button } from "@/components/ui/button";

export function NotFoundPage() {
  return (
    <div className="mx-auto max-w-lg py-16 text-center">
      <p className="label-caps">404</p>
      <h1 className="mt-2 text-2xl font-semibold tracking-tight">This page does not exist</h1>
      <p className="mt-2 text-sm text-muted-foreground">Check the address or return to the overview to continue working.</p>
      <div className="mt-5 flex justify-center">
        <Button asChild>
          <Link to="/">Back to overview</Link>
        </Button>
      </div>
    </div>
  );
}
