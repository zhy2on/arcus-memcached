#!/usr/bin/perl

use strict;
use Test::More tests => 57;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
get zkey2
zop insert zkey1 1 2 create 11 0 0
m1
zop insert zkey1 2 2
m2
zop insert zkey1 3 2
m3
zop insert zkey1 4 2
m4
zop insert zkey1 5 2
m5
zop insert zkey1 6 2
m6
zop insert zkey1 7 2
m7
zop insert zkey1 8 2
m8
zop insert zkey1 9 2
m9
zop insert zkey1 10 3
m10
zop insert zkey2 1 2 create 11 0 0
m1
zop insert zkey2 2 2
m2

zop delbyposition zkey1 0
zop count zkey1 1
getattr zkey1 count
zop delbyposition zkey1 -1..-2
zop count zkey1 9..10
getattr zkey1 count
zop delbyposition zkey1 1..0
zop count zkey1 2..3
getattr zkey1 count
zop delbyposition zkey1 3..100
zop count zkey1 7..8
getattr zkey1 count
zop insert zkey1 11 3
m11
zop insert zkey1 12 3
m12
zop delbyposition zkey1 -4..-100
zop count zkey1 4..5
getattr zkey1 count
zop delbyposition zkey1 0 drop
getattr zkey1 count
zop delbyposition zkey1 0 noreply
getattr zkey1 count
zop delbyposition zkey1 -1
getattr zkey1 count
zop delbyposition zkey2 0 drop noreply
getattr zkey2 count
zop delbyposition zkey2 0 drop
zop delbyposition zkey2 0
set kvkey 0 0 6
datumx
zop delbyposition kvkey 0
zop delbyposition zkey1 0
zop insert zkey1 1 2
m1
zop delbyposition zkey1 1..2
zop delbyposition zkey1
zop delbyposition zkey1 asc
zop delbyposition zkey1 asc 0
zop delbyposition zkey1 abc
zop delbyposition zkey1 -2..-3
zop delbyposition zkey1 0 xx
zop delbyposition zkey1 0 drop xx
zop delbyposition zkey1 0 noreply drop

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
$cmd = "zop insert zkey1 1 2 create 11 0 0"; $val = "m1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 2 2"; $val = "m2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 3 2"; $val = "m3"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 4 2"; $val = "m4"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 2"; $val = "m5"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 6 2"; $val = "m6"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 7 2"; $val = "m7"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 8 2"; $val = "m8"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 9 2"; $val = "m9"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 10 3"; $val = "m10"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 1 2 create 11 0 0"; $val = "m1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 2 2"; $val = "m2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop delbyposition zkey1 0"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 1"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=9\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 -1..-2"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 9..10"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=7\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 1..0"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 2..3"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=5\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 3..100"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 7..8"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=3\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 11 3"; $val = "m11"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 12 3"; $val = "m12"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delbyposition zkey1 -4..-100"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 4..5"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=3\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 0 drop"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=2\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 0 noreply"; $rst = "";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=1\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 -1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=0\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey2 0 drop noreply"; $rst = "";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey2 count"; $rst = "ATTR count=1\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey2 0 drop"; $rst = "DELETED_DROPPED";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop delbyposition zkey2 0"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delbyposition kvkey 0"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 0"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 1 2"; $val = "m1"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delbyposition zkey1 1..2"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 asc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 asc 0"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 -2..-3"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 0 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 0 drop xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyposition zkey1 0 noreply drop"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
