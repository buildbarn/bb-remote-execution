package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	if os.Getenv("RUN_FAKE_PYTHON") != "" {
		main()
	}
	os.Exit(m.Run())
}

func TestFakePython(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("execve() is not available on Windows")
	}

	const venvInterpreter = "_main/_hello.venv/bin/python3"
	const actualInterpreter = "python_3_12/bin/python3"
	const bothDeclarations = "PYTHON_BINARY = '" + venvInterpreter + "'\n" +
		"PYTHON_BINARY_ACTUAL = \"" + actualInterpreter + "\"\n"

	run := func(t *testing.T, stubTemplate string, interpreters map[string]string) (string, error) {
		stubPath := filepath.Join(t.TempDir(), "hello")
		require.NoError(t, os.WriteFile(stubPath, []byte(stubTemplate), 0o755))
		for path, contents := range interpreters {
			fullPath := filepath.Join(stubPath+".runfiles", path)
			require.NoError(t, os.MkdirAll(filepath.Dir(fullPath), 0o755))
			require.NoError(t, os.WriteFile(fullPath, []byte(contents), 0o755))
		}

		executable, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.Command(executable, stubPath)
		cmd.Env = []string{"RUN_FAKE_PYTHON=1"}
		output, err := cmd.CombinedOutput()
		return string(output), err
	}

	t.Run("OnlyPythonBinary", func(t *testing.T) {
		output, err := run(t, "PYTHON_BINARY = '"+actualInterpreter+"'\n", map[string]string{
			actualInterpreter: "#!/bin/sh\necho actual\n",
		})
		require.NoError(t, err)
		require.Equal(t, "actual\n", output)
	})

	t.Run("BuildTimeVenv", func(t *testing.T) {
		output, err := run(t, bothDeclarations, map[string]string{
			venvInterpreter:   "#!/bin/sh\necho venv\n",
			actualInterpreter: "#!/bin/sh\necho actual\n",
		})
		require.NoError(t, err)
		require.Equal(t, "venv\n", output)
	})

	t.Run("RuntimeVenv", func(t *testing.T) {
		output, err := run(t, bothDeclarations, map[string]string{
			actualInterpreter: "#!/bin/sh\necho actual\n",
		})
		require.NoError(t, err)
		require.Equal(t, "actual\n", output)
	})

	t.Run("NoInterpreter", func(t *testing.T) {
		output, err := run(t, bothDeclarations, nil)
		require.Error(t, err)
		require.Contains(t, output, venvInterpreter)
		require.Contains(t, output, actualInterpreter)
	})
}
