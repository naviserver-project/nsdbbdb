#
# Berkeley DB regression tests: cursor lifetime, environment flags, and
# transactional writes on checked-out handles.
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
    proc value {db key} {
        set row [ns_db 0or1row $db "GET $key"]
        if {$row eq ""} {
            return missing
        }
        set value [string trimright [ns_set value $row 0] \u0000]
        ns_set free $row
        return $value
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
            expect [value $writer x] second
        } elseif {$scenario eq "transaction"} {
            ns_db dml $writer BEGIN
            ns_db dml $writer "PUT a\nchanged"
            ns_db dml $writer "PUT d\nnew"
            ns_db dml $writer {DEL b}
            expect [value $writer a] changed
            expect [value $writer d] new
            expect [value $writer b] missing
            set row [ns_db 1row $writer {CHECK d}]
            ns_set free $row
            expect [keys $writer] {a c d}
            ns_db flush $writer
            ns_db dml $writer ABORT
            expect [value $reader a] a
            expect [value $reader d] missing
            expect [value $reader b] b

            ns_db dml $writer BEGIN
            ns_db dml $writer "PUT d\ncommitted"
            ns_db dml $writer {DEL b}
            ns_db dml $writer COMMIT
            expect [value $reader d] committed
            expect [value $reader b] missing

            ns_db dml $writer BEGIN
            ns_db dml $writer TRUNCATE
            expect [keys $writer] {}
            ns_db dml $writer ABORT
            expect [keys $reader] {a c d}

            ns_db dml $writer BEGIN
            ns_db dml $writer "PUT a\nabandoned"
            ns_db dml $writer {DEL c}
            ns_db releasehandle $writer
            set writer ""
            expect [value $reader a] a
            expect [value $reader c] c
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

        if {$envmode ne "default" && $scenario ne "transaction"} {
            # Check that the environment has transaction support. The
            # test does not rely on writes joining this transaction.
            ns_db dml $writer BEGIN
            ns_db dml $writer ABORT
        }
        if {$envmode in {legacy-private named}} {
            expect [glob -nocomplain -directory $dbdir __db.*] {}
        }
        ns_db releasehandle $reader
        if {$writer ne ""} {
            ns_db releasehandle $writer
        }
    } message options]} {
        puts stderr [dict get $options -errorinfo]
        exit 1
    }
    puts "RESULT OK"
    ns_shutdown
}

set failures 0
foreach {dbmode dbflags} {default "" onlycommitted onlycommitted} {
    foreach {envmode envflags legacyNames} {
        default        ""                       {}
        legacy         nolog,notxn              {nolog notxn}
        legacy-private nolog,notxn,noprivate    {nolog notxn noprivate}
        named          {log, txn private}       {}
    } {
        set scenarios {write cursor}
        if {$envmode ne "default"} {
            lappend scenarios transaction
        }
        foreach scenario $scenarios {
            set label "$dbmode-$envmode-$scenario"
            set dir [file join $root $label]
            set cfg [config $dir $nsd $module $dbflags $envflags]
            set input [join [list [list set scenario $scenario] [list set envmode $envmode] \
                                  [list set dbdir [file join $dir db]] $script] \n]
            set status [catch {exec $timeoutprog -k 2 10 $nsd -c -d -t $cfg << $input 2>@1} output]
            set seen {}
            foreach {old new} {nolog log notxn txn noprivate private} {
                if {[string first "'$old' is deprecated; use '$new'" $output] >= 0} {
                    lappend seen $old
                }
            }
            if {$status || $seen ne $legacyNames
                || [lsearch -exact [split $output \n] "RESULT OK"] < 0} {
                puts stderr "FAIL $label (logs in $dir); expected legacy warnings <$legacyNames>, got <$seen>\n$output"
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
