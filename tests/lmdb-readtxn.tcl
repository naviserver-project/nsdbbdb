#
# Regression tests for LMDB read transactions.
#
# Usage:
#     tclsh tests/lmdb-readtxn.tcl /path/to/nsd /path/to/nsdblmdb.so ?/path/to/mdb_stat?
#
# Each case starts nsd in command mode (-c) with its own configuration and
# a fresh LMDB environment, feeds it a script on stdin and checks what the
# script prints. A case that blocks (a read waiting for the writer lock) is
# stopped after a timeout and reported as "TIMEOUT". mdb_stat (from the
# LMDB distribution) is used to inspect the reader table; it is looked up
# on PATH when not given. The timeout is applied with GNU timeout, looked up
# as "timeout" and then "gtimeout" (the name Homebrew's coreutils use on
# macOS); set the environment variable TIMEOUT_PROG to use another one.
# Exits 0 when every case passes.
#

if {[llength $argv] ni {2 3}} {
    puts stderr "usage: tclsh [info script] /path/to/nsd /path/to/nsdblmdb.so ?/path/to/mdb_stat?"
    exit 2
}
lassign $argv nsd module mdbstat
set module [file normalize $module]
if {$mdbstat eq ""} {
    set mdbstat mdb_stat
}
set found [auto_execok $mdbstat]
if {$found eq ""} {
    puts stderr "$mdbstat not found; pass the path of mdb_stat as the third argument"
    exit 2
}
set mdbstat [file normalize [lindex $found 0]]
if {[info exists env(TIMEOUT_PROG)] && $env(TIMEOUT_PROG) ne ""} {
    set timeoutprog [lindex [auto_execok $env(TIMEOUT_PROG)] 0]
    if {$timeoutprog eq ""} {
        puts stderr "TIMEOUT_PROG $env(TIMEOUT_PROG) not found"
        exit 2
    }
} else {
    set timeoutprog ""
    foreach name {timeout gtimeout} {
        set timeoutprog [lindex [auto_execok $name] 0]
        if {$timeoutprog ne ""} {
            break
        }
    }
    if {$timeoutprog eq ""} {
        puts stderr "neither timeout nor gtimeout found; install GNU coreutils\
            (on macOS: brew install coreutils) or set TIMEOUT_PROG"
        exit 2
    }
}
set root [file normalize [file join [pwd] tests-tmp-[pid]]]
file mkdir $root
set failures 0
set timeout 20

#
# Write a configuration file for nsd with one pool "p" of 3 handles on the
# LMDB environment in $dir/db. Extra driver parameters can be given as a
# list of name value pairs.
#
proc config {dir {driverparams {}}} {
    global module nsd
    set f [open $dir/nsd.cfg w]
    puts $f [join [list \
        "ns_section ns/parameters {" \
        "    ns_param home [file dirname [file dirname [file normalize $nsd]]]" \
        "    ns_param logdir $dir" \
        "    ns_param systemlog $dir/nsd.log" \
        "    ns_param pidfile $dir/nsd.pid" \
        "}" \
        "ns_section ns/servers { ns_param test test }" \
        "ns_section ns/server/test { ns_param serverdir $dir }" \
        "ns_section ns/server/test/modules { ns_param nsdb nsdb.so }" \
        "ns_section ns/server/test/db { ns_param pools p }" \
        "ns_section ns/db/drivers { ns_param lmdb $module }" \
        "ns_section ns/db/driver/lmdb { ns_param mapsize 16MB[join [lmap {k v} $driverparams {string cat "; " [list ns_param $k $v]}] {}] }" \
        "ns_section ns/db/pools { ns_param p p }" \
        "ns_section ns/db/pool/p {" \
        "    ns_param driver lmdb" \
        "    ns_param datasource $dir/db" \
        "    ns_param connections 3" \
        "}"] \n]
    close $f
    return $dir/nsd.cfg
}

#
# Run a Tcl script inside nsd and return the lines it printed with "out"
# (nsd's own log lines go to the same stream and are dropped).
#
proc run {dir script {driverparams {}}} {
    global nsd timeout timeoutprog helpers
    set cfg [config $dir $driverparams]
    set in "proc out {s} {puts R:\$s}\n$helpers\n$script\nns_shutdown\n"
    set rc [catch {exec $timeoutprog $timeout $nsd -c -d -t $cfg << $in 2>@1} output options]
    if {$rc && [lindex [dict get $options -errorcode] 0] eq "CHILDSTATUS"
        && [lindex [dict get $options -errorcode] 2] == 124} {
        return TIMEOUT
    }
    set lines {}
    foreach line [split $output \n] {
        if {[string match R:* $line]} {
            lappend lines [string range $line 2 end]
        }
    }
    if {[llength $lines] == 0} {
        return "NO OUTPUT: $output"
    }
    return [join $lines \n]
}

proc check {name got expected} {
    global failures
    if {$got eq $expected} {
        puts "PASS $name"
    } else {
        incr failures
        puts "FAIL $name\n  expected: $expected\n  got:      $got"
    }
}

# Helpers available inside nsd. Handles are passed explicitly so a case can
# keep one open while using another.
set helpers [string map [list @MDBSTAT@ $mdbstat] {
    proc put {db key value} { ns_db dml $db "PUT $key\n$value" }
    proc get {db key} {
        set row [ns_db 0or1row $db "GET $key"]
        return [expr {$row eq "" ? "-" : [ns_set value $row 0]}]
    }
    proc check {db key} {
        return [expr {[ns_db 0or1row $db "CHECK $key"] eq "" ? 0 : 1}]
    }
    proc scan {db {n -1}} {
        set row [ns_db select $db CURSOR]
        set result {}
        while {$n != 0 && [ns_db getrow $db $row]} {
            lappend result [ns_set value $row 0]
            incr n -1
        }
        return [join $result ,]
    }
    # Reader table: "active" (a reader holds a snapshot) and "reset" (a
    # slot kept by a reset transaction) entries for this process.
    proc readers {dir} {
        set active 0; set reset 0
        # mdb_stat -r exits with status 1 even when it succeeds.
        catch {exec @MDBSTAT@ -r $dir} table
        foreach line [split $table \n] {
            if {[llength $line] == 3 && [lindex $line 0] == [pid]} {
                if {[lindex $line 2] eq "-"} { incr reset } else { incr active }
            }
        }
        return "active=$active reset=$reset"
    }
}]

#
# 1. A read does not wait for another handle's write transaction, and sees
#    the last committed data until that transaction commits.
#
set dir $root/read-during-write; file mkdir $dir
check "GET, CHECK and CURSOR do not wait for an open write transaction" \
    [run $dir {
        lassign [ns_db gethandle p 2] w r
        put $w a 1
        ns_db dml $w BEGIN
        put $w a 2
        put $w b 2
        out [get $r a]/[check $r b]/[scan $r]
        ns_db dml $w COMMIT
        out [get $r a]/[check $r b]/[scan $r]
    }] "1/0/a\n2/1/a,b"

#
# 2. A handle that has read a whole CURSOR result (or a GET or CHECK) and is
#    kept by the caller holds no snapshot, so it does not block writers.
#    Each write follows the read directly: starting another statement on
#    the reading handle would end its transaction anyway.
#
set dir $root/eof; file mkdir $dir
check "reads that reach EOF end their snapshot" \
    [run "$dir" [string map [list @DIR@ $dir/db] {
        lassign [ns_db gethandle p 2] r w
        put $w a 1; put $w b 2
        out [scan $r]
        out [lindex [readers @DIR@] 0]
        put $w c 3
        out [get $r a]
        out [lindex [readers @DIR@] 0]
        put $w d 4
        out [check $r b]
        out [lindex [readers @DIR@] 0]
        put $w e 5
        out [scan $r]
    }]] "a,b\nactive=0\n1\nactive=0\n1\nactive=0\na,b,c,d,e"

#
# 3. A CURSOR result that has not been read to the end keeps its snapshot
#    (rows come from one consistent view) without blocking writers, and
#    ends it when the next statement starts.
#
set dir $root/partial; file mkdir $dir
check "a partly read CURSOR keeps its snapshot until the next statement" \
    [run "$dir" [string map [list @DIR@ $dir/db] {
        lassign [ns_db gethandle p 2] r w
        put $w a 1; put $w b 2
        set row [ns_db select $r CURSOR]
        ns_db getrow $r $row
        put $w b 3
        out [lindex [readers @DIR@] 0]
        ns_db getrow $r $row
        out [ns_set value $row 1]
        out [get $r b]
        out [lindex [readers @DIR@] 0]
    }]] "active=1\n2\n3\nactive=0"

#
# 4. Two handles in one thread can each hold a read snapshot (MDB_NOTLS).
#
set dir $root/two-readers; file mkdir $dir
check "two handles in one thread read at the same time" \
    [run $dir {
        lassign [ns_db gethandle p 2] r1 r2
        put $r1 a 1; put $r1 b 2
        set row1 [ns_db select $r1 CURSOR]
        set row2 [ns_db select $r2 CURSOR]
        set out {}
        while {[ns_db getrow $r1 $row1] && [ns_db getrow $r2 $row2]} {
            lappend out [ns_set value $row1 0][ns_set value $row2 0]
        }
        out [join $out ,]
    }] "aa,bb"

#
# 5. Reads inside BEGIN see pending writes and EOF leaves the transaction
#    open. ABORT undoes a PUT insert, a PUT update, and a DEL.
#
set dir $root/begin; file mkdir $dir
check "reads keep BEGIN open and ABORT rolls back PUT and DEL" \
    [run $dir {
        lassign [ns_db gethandle p 2] w r
        put $w a 1
        put $w c 3
        ns_db dml $w BEGIN
        put $w b 2
        out [scan $w]/[get $w b]/[check $w b]
        put $w a changed
        ns_db dml $w "DEL c"
        out [get $w a]/[get $w b]/[get $w c]/[scan $w]
        ns_db dml $w ABORT
        out [get $r a]/[get $r b]/[get $r c]/[scan $r]
    }] "a,b,c/2/1\nchanged/2/-/a,b\n1/-/3/a,c"

#
# 6. Reader slots. By default a read releases its slot when it ends, so
#    idle handles hold none. With reusereadtransactions, each handle keeps
#    one slot: between reads its transaction is reset, holding the slot but
#    no snapshot, and the slot stays while the pool keeps the handle open.
#
set slots {
    lassign [ns_db gethandle p 2] r1 r2
    put $r2 a 1
    out [readers @DIR@]
    scan $r1; get $r1 a; check $r1 a; scan $r1
    out [readers @DIR@]
    scan $r2
    out [readers @DIR@]
    ns_db releasehandle $r1; ns_db releasehandle $r2
    out [readers @DIR@]
}
set dir $root/slots-default; file mkdir $dir
check "by default reads release their reader slot" \
    [run $dir [string map [list @DIR@ $dir/db] $slots]] \
    "active=0 reset=0\nactive=0 reset=0\nactive=0 reset=0\nactive=0 reset=0"

set dir $root/slots-reuse; file mkdir $dir
check "with reusereadtransactions each handle keeps one reset reader slot" \
    [run $dir [string map [list @DIR@ $dir/db] $slots] {reusereadtransactions true}] \
    "active=0 reset=0\nactive=0 reset=1\nactive=0 reset=2\nactive=0 reset=2"

#
# 7. With reusereadtransactions, a renewed transaction sees later writes,
#    and a partly read CURSOR still keeps its snapshot until the next
#    statement.
#
set dir $root/reuse-reads; file mkdir $dir
check "renewed read transactions see later writes" \
    [run $dir [string map [list @DIR@ $dir/db] {
        lassign [ns_db gethandle p 2] r w
        put $w a 1
        out [get $r a]
        put $w a 2; put $w b 3
        out [get $r a]/[check $r b]/[scan $r]
        set row [ns_db select $r CURSOR]
        ns_db getrow $r $row
        put $w b 4
        out [lindex [readers @DIR@] 0]
        ns_db getrow $r $row
        out [ns_set value $row 1]
        out [get $r b]
        out [lindex [readers @DIR@] 0]
    }] {reusereadtransactions true}] "1\n2/1/a,b\nactive=1\n3\n4\nactive=0"

if {$failures == 0} {
    file delete -force $root
    puts "all tests passed"
} else {
    puts "$failures test(s) failed; logs in $root"
}
exit [expr {$failures != 0}]
