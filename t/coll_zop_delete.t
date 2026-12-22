#!/usr/bin/perl

use strict;
use Test::More tests => 34;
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
zop insert zkey1 5 0

zop insert zkey2 1 2 create 11 0 0
m1

zop delete zkey1 2
m1
getattr zkey1 count
zop delete zkey1 2 drop
m2
getattr zkey1 count
zop delete zkey1 2 noreply
m3
getattr zkey1 count
zop delete zkey1 2 drop noreply
m4
getattr zkey1 count
zop delete zkey1 0

getattr zkey1 count
zop delete zkey2 2 drop
m1

zop delete zkey2 2
m1
set kvkey 0 0 6
datumx
zop delete kvkey 2
m1
zop delete zkey1 2
m1
zop delete zkey1 2
m10
zop delete zkey1
zop delete zkey1 abc
zop delete zkey1 -1
zop delete zkey1 2 xx
zop delete zkey1 2 drop xx
zop delete zkey1 2 noreply drop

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
$cmd = "zop insert zkey1 5 0\r\n"; $val = ""; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 1 2 create 11 0 0"; $val = "m1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop delete zkey1 2"; $val = "m1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=4\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 2 drop"; $val = "m2"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=3\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 2 noreply"; $val = "m3"; $rst = "";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=2\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 2 drop noreply"; $val = "m4"; $rst = "";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=1\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 0\r\n"; $val = ""; $rst = "DELETED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=0\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey2 2 drop"; $val = "m1"; $rst = "DELETED_DROPPED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Fail Cases
$cmd = "zop delete zkey2 2"; $val = "m1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delete kvkey 2"; $val = "m1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delete zkey1 2"; $val = "m1"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delete zkey1 2"; $val = "m10";
$rst = "CLIENT_ERROR bad data chunk";
mem_cmd_is($sock, $cmd, $val, $rst);
$rst = "ERROR unknown command";
Test::More::is(scalar(<$sock>), "$rst\r\n", "zop delete : $rst");
$cmd = "zop delete zkey1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 -1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 2 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 2 drop xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delete zkey1 2 noreply drop"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
