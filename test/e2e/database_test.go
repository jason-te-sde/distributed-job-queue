package e2e

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// The tests of this file need no cluster and no build tag. They check where the
// database of a run is and how the suite reaches it: the PostgreSQL pod of
// deploy/kind/postgres.yaml by default, or the database that
// JOBQUEUE_E2E_DATABASE_URL names, whose URL must not appear on any command
// line.

// externalURL is a URL whose password and host no command line may show.
const externalURL = "postgresql://doadmin:s3cret-pass@private-db-host:25060/djq_run1?sslmode=require"

// requireNoURLOnCommandLines fails the test if a recorded command line shows
// the password or the host of externalURL.
func requireNoURLOnCommandLines(t *testing.T, cmds [][]string) {
	t.Helper()
	for _, c := range cmds {
		for _, a := range c {
			if strings.Contains(a, "s3cret-pass") || strings.Contains(a, "private-db-host") {
				t.Errorf("a command line shows the database URL: %q", c)
			}
		}
	}
}

// applied says whether one of cmds applies manifest.
func applied(cmds [][]string, manifest string) bool {
	return slices.ContainsFunc(cmds, func(c []string) bool {
		file, ok := flagValue(c, "--filename")
		return slices.Contains(c, "apply") && ok && file == manifest
	})
}

// databaseSecretArg returns the argument of the command that creates the
// Secret the chart reads, which carries its url key, and whether there was
// one.
func databaseSecretArg(cmds [][]string) (string, bool) {
	for _, c := range cmds {
		if !slices.Contains(c, "secret") || !slices.Contains(c, databaseSecret) {
			continue
		}
		for _, a := range c {
			if strings.HasPrefix(a, "--from-literal=url=") || strings.HasPrefix(a, "--from-file=url=") {
				return a, true
			}
		}
	}
	return "", false
}

// TestPsqlArgsUseThePostgresPodByDefault checks that without an external
// database the queries of the suite run in the PostgreSQL pod, as before.
func TestPsqlArgsUseThePostgresPodByDefault(t *testing.T) {
	t.Setenv(databaseURLEnv, "")
	args := psqlArgs("SELECT 1")
	want := []string{"exec", "deploy/postgres", "--", "psql", "--username=postgres", "--dbname=postgres"}
	if len(args) < len(want) || !slices.Equal(args[:len(want)], want) {
		t.Errorf("psqlArgs = %q, want it to start with %q", args, want)
	}
	if got := args[len(args)-2:]; !slices.Equal(got, []string{"--command", "SELECT 1"}) {
		t.Errorf("psqlArgs = %q, want it to end with the query", args)
	}
}

// TestPsqlArgsUseTheClientPodWithAnExternalDatabase checks that with an
// external database the queries run in the client pod, which reads the URL
// from its environment: the shell in the pod expands the variable, so the URL
// is not on the command line.
func TestPsqlArgsUseTheClientPodWithAnExternalDatabase(t *testing.T) {
	t.Setenv(databaseURLEnv, externalURL)
	args := psqlArgs("SELECT 1")
	requireNoURLOnCommandLines(t, [][]string{args})
	if want := []string{"exec", "deploy/" + psqlClientDeploy, "--"}; len(args) < 3 || !slices.Equal(args[:3], want) {
		t.Errorf("psqlArgs = %q, want it to start with %q", args, want)
	}
	if !slices.ContainsFunc(args, func(a string) bool { return strings.Contains(a, `--dbname="$`+psqlClientURLVar+`"`) }) {
		t.Errorf("psqlArgs = %q, want psql to connect to the URL in $%s of the pod", args, psqlClientURLVar)
	}
	if got := args[len(args)-2:]; !slices.Equal(got, []string{"--command", "SELECT 1"}) {
		t.Errorf("psqlArgs = %q, want it to end with the query", args)
	}
}

// TestInstallDatabaseUsesThePodByDefault checks that without an external
// database the run starts its own PostgreSQL pod and points the chart at it.
func TestInstallDatabaseUsesThePodByDefault(t *testing.T) {
	r := withFakeCluster(t)
	t.Setenv(databaseURLEnv, "")
	installDatabase(t, t.TempDir())
	cmds := r.commands()
	if !applied(cmds, postgresManifest) {
		t.Errorf("the PostgreSQL pod was not applied: %q", cmds)
	}
	if applied(cmds, psqlClientManifest) {
		t.Errorf("the client pod was applied without an external database: %q", cmds)
	}
	if arg, ok := databaseSecretArg(cmds); !ok || arg != "--from-literal=url="+podDatabaseURL {
		t.Errorf("the Secret %s was made with %q, want the URL of the pod", databaseSecret, arg)
	}
}

// TestInstallDatabaseWithAnExternalURL checks that an external database
// replaces the PostgreSQL pod, that its URL reaches the Secret through a file
// that only its owner can read, and that no command line shows it.
func TestInstallDatabaseWithAnExternalURL(t *testing.T) {
	r := withFakeCluster(t)
	t.Setenv(databaseURLEnv, externalURL)
	installDatabase(t, t.TempDir())
	cmds := r.commands()
	requireNoURLOnCommandLines(t, cmds)
	if applied(cmds, postgresManifest) {
		t.Errorf("the PostgreSQL pod was applied although %s names a database: %q", databaseURLEnv, cmds)
	}
	if !applied(cmds, psqlClientManifest) {
		t.Errorf("the client pod was not applied: %q", cmds)
	}
	arg, ok := databaseSecretArg(cmds)
	path, fromFile := strings.CutPrefix(arg, "--from-file=url=")
	if !ok || !fromFile {
		t.Fatalf("the Secret %s was made with %q, want --from-file=url=<file>", databaseSecret, arg)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != externalURL {
		t.Errorf("the file of the Secret holds %q (%v), want the URL", content, err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("the file of the Secret: %v, %v; want mode 0600", info, err)
	}
}

// TestPsqlClientManifestReadsTheSecret checks that the client pod takes the URL
// from the Secret that installDatabase makes, under the variable that
// psqlArgs expands, and has the name that psqlArgs execs into.
func TestPsqlClientManifestReadsTheSecret(t *testing.T) {
	manifest, err := os.ReadFile(psqlClientManifest)
	if err != nil {
		t.Fatalf("%v", err)
	}
	for _, want := range []string{
		"name: " + psqlClientDeploy + "\n",
		"name: " + psqlClientURLVar + "\n",
		"name: " + databaseSecret + "\n",
		"key: url\n",
	} {
		if !strings.Contains(string(manifest), want) {
			t.Errorf("%s does not contain %q", psqlClientManifest, want)
		}
	}
}
