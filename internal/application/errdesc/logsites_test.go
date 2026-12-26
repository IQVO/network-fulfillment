package errdesc_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// redacting are the calls whose result is safe to use as an error attribute.
var redacting = map[string]bool{"Log": true, "Safe": true, "Describe": true, "sanitizeErr": true, "loggableErrors": true}

// Every log call in cmd/ and internal/ that carries an error attribute passes
// it through a redacting call: HTTP 500, MCP and A2A unexpected errors, the
// outbox relay, sweepers, background jobs, readiness and the next one added.
func TestEveryLoggedErrorIsRedacted(t *testing.T) {
	sites := 0
	for _, root := range []string{"../../../cmd", "../../../internal"} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			found, raw := errorAttributes(file)
			sites += found
			for _, pos := range raw {
				t.Errorf("%s: error attribute is not redacted", fset.Position(pos))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if sites == 0 {
		t.Fatal("found no log call with an error attribute: the scan is broken")
	}
}

// errorAttributes counts the error attributes of every call in file and
// returns the positions of those whose value is not redacted.
func errorAttributes(file *ast.File) (found int, raw []token.Pos) {
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		for i := 0; i+1 < len(call.Args); i++ {
			if !isErrorKey(call.Args[i]) {
				continue
			}
			found++
			if value, ok := call.Args[i+1].(*ast.CallExpr); !ok || !redacting[calledName(value)] {
				raw = append(raw, call.Args[i].Pos())
			}
		}
		return true
	})
	return found, raw
}

func isErrorKey(e ast.Expr) bool {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return false
	}
	key, err := strconv.Unquote(lit.Value)
	return err == nil && (key == "err" || key == "error" || key == "errors")
}

func calledName(c *ast.CallExpr) string {
	switch f := c.Fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return f.Sel.Name
	}
	return ""
}
