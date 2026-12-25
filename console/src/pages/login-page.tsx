import { useState } from "react";
import { useForm } from "react-hook-form";
import { zodResolver } from "@hookform/resolvers/zod";
import { z } from "zod";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ApiError } from "@/lib/api";
import { useLogin, useRegister } from "@/lib/queries";

const loginSchema = z.object({
  email: z.string().email("Enter a valid email address"),
  password: z.string().min(1, "Password is required"),
  organization_id: z.string().optional(),
});

const registerSchema = z.object({
  email: z.string().email("Enter a valid email address"),
  password: z.string().min(8, "Use at least 8 characters"),
  organization_name: z.string().max(120, "Use at most 120 characters").optional(),
});

type Mode = "login" | "register";

export function LoginPage() {
  const [mode, setMode] = useState<Mode>("login");
  const [serverError, setServerError] = useState<string | null>(null);
  const login = useLogin();
  const register = useRegister();

  const loginForm = useForm<z.infer<typeof loginSchema>>({
    resolver: zodResolver(loginSchema),
    defaultValues: { email: "", password: "" },
  });
  const registerForm = useForm<z.infer<typeof registerSchema>>({
    resolver: zodResolver(registerSchema),
    defaultValues: { email: "", password: "", organization_name: "" },
  });

  const describeError = (err: unknown) => {
    if (err instanceof ApiError) {
      if (err.issues.length > 0) return err.message + " " + err.issues.map((i) => i.message).join("; ");
      return err.message;
    }
    return err instanceof Error ? err.message : "Request failed";
  };

  const onLogin = loginForm.handleSubmit((values) => {
    setServerError(null);
    const body: { email: string; password: string; organization_id?: string } = { email: values.email, password: values.password };
    if (values.organization_id?.trim()) body.organization_id = values.organization_id.trim();
    login.mutate(body, { onError: (err) => setServerError(describeError(err)) });
  });

  const onRegister = registerForm.handleSubmit((values) => {
    setServerError(null);
    const body: { email: string; password: string; organization_name?: string } = { email: values.email, password: values.password };
    if (values.organization_name?.trim()) body.organization_name = values.organization_name.trim();
    register.mutate(body, { onError: (err) => setServerError(describeError(err)) });
  });

  const switchMode = (next: Mode) => {
    setMode(next);
    setServerError(null);
  };

  return (
    <div className="flex min-h-dvh flex-col bg-background">
      <header className="border-b border-border bg-card">
        <div className="mx-auto flex max-w-5xl items-baseline gap-2.5 px-4 py-4 sm:px-6">
          <span className="text-lg font-semibold tracking-tight">Spindle</span>
          <span className="text-sm text-muted-foreground">Workflow control plane</span>
        </div>
      </header>

      <main className="mx-auto grid w-full max-w-5xl flex-1 gap-8 px-4 py-8 sm:px-6 md:grid-cols-[1fr_400px] md:items-start md:py-14">
        <section className="space-y-4">
          <h1 className="text-2xl font-semibold tracking-tight sm:text-3xl">Run durable workflows on your own infrastructure.</h1>
          <p className="max-w-lg text-sm leading-relaxed text-muted-foreground">
            Spindle stores every run, task, attempt and lease in PostgreSQL, dispatches work to workers through NATS JetStream,
            and keeps the execution history inspectable from first event to final output.
          </p>
          <ul className="space-y-1.5 text-sm text-muted-foreground">
            <li>Immutable workflow versions with DAG validation</li>
            <li>Retries, timeouts, leases and cooperative cancellation</li>
            <li>Live run events, captured logs and cron schedules</li>
          </ul>
        </section>

        <section className="rounded-lg border border-border bg-card p-5">
          <div className="mb-4 flex gap-1 rounded-md bg-muted p-1" role="group" aria-label="Authentication mode">
            <button
              type="button"
              aria-pressed={mode === "login"}
              className={"min-h-11 flex-1 rounded px-3 text-sm font-medium sm:min-h-9 " + (mode === "login" ? "bg-card text-foreground shadow-sm" : "text-muted-foreground hover:text-foreground active:bg-background")}
              onClick={() => switchMode("login")}
            >
              Sign in
            </button>
            <button
              type="button"
              aria-pressed={mode === "register"}
              className={"min-h-11 flex-1 rounded px-3 text-sm font-medium sm:min-h-9 " + (mode === "register" ? "bg-card text-foreground shadow-sm" : "text-muted-foreground hover:text-foreground active:bg-background")}
              onClick={() => switchMode("register")}
            >
              Create account
            </button>
          </div>

          {serverError ? (
            <p role="alert" className="mb-4 rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-900">
              {serverError}
            </p>
          ) : null}

          {mode === "login" ? (
            <form onSubmit={onLogin} className="space-y-4" noValidate>
              <div className="space-y-1.5">
                <Label htmlFor="login-email">Email</Label>
                <Input id="login-email" type="email" autoComplete="email" {...loginForm.register("email")} aria-invalid={!!loginForm.formState.errors.email} />
                {loginForm.formState.errors.email ? <p className="text-xs text-red-800">{loginForm.formState.errors.email.message}</p> : null}
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="login-password">Password</Label>
                <Input id="login-password" type="password" autoComplete="current-password" {...loginForm.register("password")} aria-invalid={!!loginForm.formState.errors.password} />
                {loginForm.formState.errors.password ? <p className="text-xs text-red-800">{loginForm.formState.errors.password.message}</p> : null}
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="login-org">
                  Organization ID <span className="font-normal text-muted-foreground">(optional)</span>
                </Label>
                <Input id="login-org" placeholder="Defaults to your first organization" {...loginForm.register("organization_id")} />
              </div>
              <Button type="submit" className="w-full" disabled={login.isPending}>
                {login.isPending ? "Signing in..." : "Sign in"}
              </Button>
            </form>
          ) : (
            <form onSubmit={onRegister} className="space-y-4" noValidate>
              <div className="space-y-1.5">
                <Label htmlFor="register-email">Email</Label>
                <Input id="register-email" type="email" autoComplete="email" {...registerForm.register("email")} aria-invalid={!!registerForm.formState.errors.email} />
                {registerForm.formState.errors.email ? <p className="text-xs text-red-800">{registerForm.formState.errors.email.message}</p> : null}
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="register-password">Password</Label>
                <Input id="register-password" type="password" autoComplete="new-password" {...registerForm.register("password")} aria-invalid={!!registerForm.formState.errors.password} />
                <p className="text-xs text-muted-foreground">At least 8 characters.</p>
                {registerForm.formState.errors.password ? <p className="text-xs text-red-800">{registerForm.formState.errors.password.message}</p> : null}
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="register-org">
                  Organization name <span className="font-normal text-muted-foreground">(optional)</span>
                </Label>
                <Input id="register-org" autoComplete="organization" {...registerForm.register("organization_name")} />
              </div>
              <Button type="submit" className="w-full" disabled={register.isPending}>
                {register.isPending ? "Creating account..." : "Create account"}
              </Button>
            </form>
          )}
        </section>
      </main>
      <footer className="border-t border-border px-4 py-3 text-center text-xs text-muted-foreground sm:px-6">
        Draft without direction. ENERGY 1 / RHYTHM 1 / MOTION 1.
      </footer>
    </div>
  );
}
