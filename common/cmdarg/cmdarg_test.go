package cmdarg

import (
	"flag"
	"slices"
	"strings"
	"testing"
)

func TestArgSnapshot(t *testing.T) {
	var args Arg
	if got := args.Snapshot(); got != (ArgSnapshot{}) {
		t.Fatalf("未传参数时统计应为零，得到 %v", got)
	}

	flags := flag.NewFlagSet("测试", flag.ContinueOnError)
	flags.Var(&args, "config", "")
	flags.Var(&args, "c", "")
	if err := flags.Parse([]string{"-config=", "-c", "a", "-config", " ", "-c=", "-c", "A", "-config=a", "-c=a"}); err != nil {
		t.Fatal(err)
	}
	want := []string{"", "a", " ", "", "A", "a", "a"}
	snapshot := args.Snapshot()
	if !slices.Equal(args, want) || args.String() != strings.Join(want, " ") {
		t.Fatal("参数内容、顺序或字符串表示发生变化")
	}
	if err := args.Set("b"); err != nil {
		t.Fatal(err)
	}
	if snapshot != (ArgSnapshot{Total: 7, Empty: 2, Distinct: 4, Duplicates: 3}) {
		t.Fatalf("参数统计错误，得到 %v", snapshot)
	}

	// Different inputs with identical counts must be indistinguishable.
	other := Arg{"不同", "不同", "", "值", "", "值", "文本"}
	if other.Snapshot() != snapshot {
		t.Fatal("相同计数的快照不应因参数内容而异")
	}
}
