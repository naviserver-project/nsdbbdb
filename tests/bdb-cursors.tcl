#
# Regression tests for issue #10: writes on two checked-out handles must
# complete both with and without a CURSOR or CHECK on the other handle.
#
if {[llength $argv] != 2} {
    puts stderr "usage: tclsh [info script] /path/to/nsd /path/to/nsdbbdb.so"
    exit 2
}
lassign $argv nsd module
set nsd [file normalize $nsd]
set module [file normalize $module]

set programs {timeout gtimeout}
if {[info exists env(TIMEOUT_PROG)] && $env(TIMEOUT_PROG) ne ""} {
    set programs [list $env(TIMEOUT_PROG)]
}
set timeoutprog ""
foreach program $programs {
    set timeoutprog [lindex [auto_execok $program] 0]
    if {$timeoutprog ne ""} {break}
}
if {$timeoutprog eq ""} {
    puts stderr "no timeout program found; install GNU coreutils or set TIMEOUT_PROG"
    exit 2
}

set root [file normalize [file join [pwd] tests-tmp-bdb-[pid]]]
file mkdir $root

proc config {dir nsd module dbflags envflags} {
    file mkdir $dir
    set settings [list [list ns_param home [file join $dir db]]]
    if {$dbflags ne ""} {
        lappend settings [list ns_param dbflags $dbflags]
    }
    if {$envflags ne ""} {
        lappend settings [list ns_param envflags $envflags]
    }
    set cfg [file join $dir nsd.cfg]
    set f [open $cfg w]
    puts $f [join [list \
        "ns_section ns/parameters {" \
        [list ns_param home [file dirname [file dirname $nsd]]] \
        [list ns_param systemlog [file join $dir nsd.log]] \
        [list ns_param pidfile [file join $dir nsd.pid]] \
        "}" \
        "ns_section ns/servers { ns_param test test }" \
        [list ns_section ns/server/test [list ns_param serverdir $dir]] \
        "ns_section ns/server/test/modules { ns_param nsdb nsdb.so }" \
        "ns_section ns/server/test/db { ns_param pools p }" \
        [list ns_section ns/db/drivers [list ns_param bdb $module]] \
        [list ns_section ns/db/driver/bdb [join $settings \n]] \
        "ns_section ns/db/pools { ns_param p p }" \
        "ns_section ns/db/pool/p {" \
        "    ns_param driver bdb" \
        "    ns_param datasource btree:t.db" \
        "    ns_param connections 3" \
        "}"] \n]
    close $f
    return $cfg
}

set script {
    proc keys {db} {
        set row [ns_db select $db CURSOR]
        set keys {}
        while {[ns_db getrow $db $row]} {
            lappend keys [string trimright [ns_set value $row 0] \u0000]
        }
        return $keys
    }
    proc expect {actual expected} {
        if {$actual ne $expected} {error "expected <$expected>, got <$actual>"}
    }

    if {[catch {
        lassign [ns_db gethandle p 2] writer reader
        foreach key {a b c} {ns_db dml $writer "PUT $key\n$key"}

        if {$scenario eq "write"} {
            # No cursor or read has run: a write through the second handle
            # used to wait on locks left by the first handle's completed PUTs.
            ns_db dml $reader "PUT x\nsecond"
            set row [ns_db 1row $writer {GET x}]
            expect [string trimright [ns_set value $row 0] \u0000] second
            ns_set free $row
        } else {
            # Both handles stay checked out. No intervening flush or new
            # statement on the reader is allowed to hide a stale cursor.
            expect [keys $writer] {a b c}
            expect [keys $reader] {a b c}
            ns_db dml $writer {DEL b}
            expect [keys $reader] {a c}
            ns_db dml $writer TRUNCATE
            expect [keys $reader] {}
            ns_db dml $writer "PUT d\nvalue"

            # CHECK's result contains only a status; a write must be possible
            # while that row is pending on another handle.
            set row [ns_db select $reader {CHECK d}]
            ns_db dml $writer {DEL d}
            expect [ns_db getrow $reader $row] 1
            expect [ns_db getrow $reader $row] 0
            expect [keys $writer] {}
        }

        ns_db releasehandle $reader
        ns_db releasehandle $writer
    } message options]} {
        puts stderr [dict get $options -errorinfo]
        exit 1
    }
    puts "RESULT OK"
    ns_shutdown
}

set failures 0
foreach {dbmode dbflags} {default "" onlycommitted onlycommitted} {
    foreach {envmode envflags} {default "" legacy nolog,notxn} {
        foreach scenario {write cursor} {
            set label "$dbmode-$envmode-$scenario"
            set dir [file join $root $label]
            set cfg [config $dir $nsd $module $dbflags $envflags]
            set input "[list set scenario $scenario]\n$script"
            if {[catch {exec $timeoutprog -k 2 10 $nsd -c -d -t $cfg << $input 2>@1} output]
                || [lsearch -exact [split $output \n] "RESULT OK"] < 0} {
                puts stderr "FAIL $label (logs in $dir)\n$output"
                incr failures
            } else {
                puts "PASS $label"
                file delete -force $dir
            }
        }
    }
}
if {$failures == 0} {
    file delete -force $root
}
exit [expr {$failures != 0}]
