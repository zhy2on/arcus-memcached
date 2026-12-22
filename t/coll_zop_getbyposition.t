#!/usr/bin/perl

use strict;
use Test::More tests => 36;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
get zkey2
zop insert zkey1 1 0x01 2 create 11 0 0
m1
zop insert zkey1 2 2
m2
zop insert zkey1 5 1
a
zop insert zkey1 5 1
b
zop insert zkey1 5 0x03 1
c
zop insert zkey1 9 2
m9
zop insert zkey2 3 2 create 11 0 0
m3

zop getbyposition zkey1 0
zop getbyposition zkey1 -1
zop getbyposition zkey1 1..3
zop getbyposition zkey1 3..1
zop getbyposition zkey1 -1..-3
zop getbyposition zkey1 -3..-1
zop getbyposition zkey1 4..100
zop getbyposition zkey1 0..-1
zop getbyposition zkey1 -100..1
zop getbyposition zkey1 -2 delete
zop getbyposition zkey1 0..1 drop
zop getbyposition zkey1 0..-1
zop getbyposition zkey2 0 drop

zop getbyposition zkey2 0
set kvkey 0 0 6
datumx
zop getbyposition kvkey 0
zop getbyposition zkey1 3
zop getbyposition zkey1 -4
zop getbyposition zkey1 3..10
zop getbyposition zkey1
zop getbyposition zkey1 abc
zop getbyposition zkey1 asc 0
zop getbyposition zkey1 0 xx
zop getbyposition zkey1 0 delete xx

delete kvkey
delete zkey1
=cut

my $engine = shift;
my $server = get_memcached($engine);
my $sock = $server->sock;

my $cmd;
my $val;
my $rst;

# Initialize
$cmd = "get kvkey"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "get zkey1"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "get zkey2"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 1 0x01 2 create 11 0 0"; $val = "m1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 2 2"; $val = "m2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 1"; $val = "a"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 1"; $val = "b"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 0x03 1"; $val = "c"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 9 2"; $val = "m9"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 3 2 create 11 0 0"; $val = "m3"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop getbyposition zkey1 0";
$rst = "VALUE 11 1
1 0x01 2 m1
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 -1";
$rst = "VALUE 11 1
9 2 m9
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 1..3";
$rst = "VALUE 11 3
2 2 m2
5 1 a
5 1 b
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 3..1";
$rst = "VALUE 11 3
5 1 b
5 1 a
2 2 m2
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 -1..-3";
$rst = "VALUE 11 3
9 2 m9
5 0x03 1 c
5 1 b
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 -3..-1";
$rst = "VALUE 11 3
5 1 b
5 0x03 1 c
9 2 m9
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 4..100";
$rst = "VALUE 11 2
5 0x03 1 c
9 2 m9
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 0..-1";
$rst = "VALUE 11 6
1 0x01 2 m1
2 2 m2
5 1 a
5 1 b
5 0x03 1 c
9 2 m9
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 -100..1";
$rst = "VALUE 11 2
1 0x01 2 m1
2 2 m2
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 -2 delete";
$rst = "VALUE 11 1
5 0x03 1 c
DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 0..1 drop";
$rst = "VALUE 11 2
1 0x01 2 m1
2 2 m2
DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 0..-1";
$rst = "VALUE 11 3
5 1 a
5 1 b
9 2 m9
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey2 0 drop";
$rst = "VALUE 11 1
3 2 m3
DELETED_DROPPED";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop getbyposition zkey2 0"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop getbyposition kvkey 0"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 3"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 -4"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 3..10"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 asc 0"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 0 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyposition zkey1 0 delete xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
