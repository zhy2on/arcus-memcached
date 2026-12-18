#!/usr/bin/perl

use strict;
use Test::More tests => 29;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
get zkey2
zop insert zkey1 10 7 create 11 0 0
member1
zop insert zkey1 1.5 0x01 7
member2
zop insert zkey1 -inf 9
member  3
zop insert zkey1 20 0

zop insert zkey1 5 3
a\0b
zop insert zkey2 1e3 7 create 11 0 0
member1

zop get zkey1 7
member1
zop get zkey1 7
member2
zop get zkey1 9
member  3
zop get zkey1 0

zop get zkey1 3
a\0b
zop get zkey1 7 delete
member1
zop get zkey1 7 drop
member2
zop get zkey2 7 drop
member1

zop get zkey2 7
member1
set kvkey 0 0 6
datumx
zop get kvkey 7
member1
zop get zkey1 7
member1
zop get zkey1 7
member10
zop get zkey1 abc
zop get zkey1 -1
zop get zkey1 7 xx
zop get zkey1 7 delete xx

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
$cmd = "zop insert zkey1 10 7 create 11 0 0"; $val = "member1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 1.5 0x01 7"; $val = "member2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 -inf 9"; $val = "member  3"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 20 0\r\n"; $val = ""; $rst = "STORED"; # empty member
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 3"; $val = "a\0b"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 1e3 7 create 11 0 0"; $val = "member1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop get zkey1 7"; $val = "member1";
$rst = "VALUE 11 1
10 7 member1
END";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 7"; $val = "member2";
$rst = "VALUE 11 1
1.5 0x01 7 member2
END";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 9"; $val = "member  3";
$rst = "VALUE 11 1
-inf 9 member  3
END";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 0\r\n"; $val = "";
$rst = "VALUE 11 1\n20 0 \nEND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 3"; $val = "a\0b";
$rst = "VALUE 11 1
5 3 a\0b
END";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 7 delete"; $val = "member1";
$rst = "VALUE 11 1
10 7 member1
DELETED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 7 drop"; $val = "member2";
$rst = "VALUE 11 1
1.5 0x01 7 member2
DELETED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey2 7 drop"; $val = "member1";
$rst = "VALUE 11 1
1000 7 member1
DELETED_DROPPED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Fail Cases
$cmd = "zop get zkey2 7"; $val = "member1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get kvkey 7"; $val = "member1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 7"; $val = "member1"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop get zkey1 7"; $val = "member10";
$rst = "CLIENT_ERROR bad data chunk";
mem_cmd_is($sock, $cmd, $val, $rst);
$rst = "ERROR unknown command";
Test::More::is(scalar(<$sock>), "$rst\r\n", "zop get : $rst");
$cmd = "zop get zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop get zkey1 -1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop get zkey1 7 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop get zkey1 7 delete xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
