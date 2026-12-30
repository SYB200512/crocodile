package task

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// TestTaskHandlersUseGlobalGetID guards against CreateTask/CloneTask ever
// bypassing utils.GetID (and thus the MySQL global sequence).
func TestTaskHandlersUseGlobalGetID(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "task.go", nil, 0)
	if err != nil {
		t.Fatalf("parse task.go: %v", err)
	}
	for _, fnName := range []string{"CreateTask", "CloneTask"} {
		var fn *ast.FuncDecl
		for _, decl := range file.Decls {
			if f, ok := decl.(*ast.FuncDecl); ok && f.Name.Name == fnName {
				fn = f
				break
			}
		}
		if fn == nil {
			t.Fatalf("function %s not found in task.go", fnName)
		}
		getIDPos := -1
		createTaskPos := -1
		var errCheckPositions []int
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.CallExpr:
				if sel, ok := node.Fun.(*ast.SelectorExpr); ok {
					if ident, ok := sel.X.(*ast.Ident); ok {
						if ident.Name == "utils" && sel.Sel.Name == "GetID" && getIDPos == -1 {
							getIDPos = fset.Position(node.Pos()).Offset
						}
						if ident.Name == "model" && sel.Sel.Name == "CreateTask" && createTaskPos == -1 {
							createTaskPos = fset.Position(node.Pos()).Offset
						}
					}
				}
			case *ast.IfStmt:
				// Detect `if err != nil { ... }` error checks; the handler must
				// perform one after GetID and before model.CreateTask.
				if bin, ok := node.Cond.(*ast.BinaryExpr); ok && bin.Op == token.NEQ {
					if ident, ok := bin.X.(*ast.Ident); ok && ident.Name == "err" {
						errCheckPositions = append(errCheckPositions, fset.Position(node.Pos()).Offset)
					}
				}
			}
			return true
		})
		if getIDPos == -1 {
			t.Fatalf("%s does not call utils.GetID", fnName)
		}
		if createTaskPos == -1 {
			t.Fatalf("%s does not call model.CreateTask", fnName)
		}
		errChecked := false
		for _, pos := range errCheckPositions {
			if getIDPos < pos && pos < createTaskPos {
				errChecked = true
				break
			}
		}
		if !errChecked {
			t.Fatalf("%s must check the utils.GetID error before model.CreateTask (getID=%d createTask=%d checks=%v)",
				fnName, getIDPos, createTaskPos, errCheckPositions)
		}
	}
}
