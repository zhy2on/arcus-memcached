#!/usr/bin/perl

use strict;
use Test::More tests => 33;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
get zkey2
get zkey3
zop insert zkey1 1 0x01 2 create 11 0 0
m1
zop insert zkey1 2 2
m2
zop insert zkey1 3 2
m3
zop insert zkey1 4 2
m4
zop insert zkey1 5 2
m5
zop insert zkey2 3 2 create 11 0 0
m3
zop create zkey3 11 0 0

zop randget zkey1 0
zop randget zkey1 10
zop randget zkey1 2
zop randget zkey1 1 delete
getattr zkey1 count
zop randget zkey1 2 drop
getattr zkey1 count
zop randget zkey1 1000
zop randget zkey2 0 drop

zop randget zkey2 1
set kvkey 0 0 6
datumx
zop randget kvkey 1
zop randget zkey3 1
zop randget zkey1 1001
zop randget zkey1
zop randget zkey1 abc
zop randget zkey1 -1
zop randget zkey1 1 xx
zop randget zkey1 1 delete xx

delete kvkey
delete zkey1
delete zkey3
=cut

my $engine = shift;
my $server = get_memcached($engine);
my $sock = $server->sock;

my $cmd;
my $val;
my $rst;

my %elems = ("1 0x01 2 m1" => 1, "2 2 m2" => 1, "3 2 m3" => 1,
             "4 2 m4" => 1, "5 2 m5" => 1);

# random elements are checked by count, membership and uniqueness
sub zop_randget_is {
    my ($args, $ecount, $tail) = @_;
    print $sock "zop randget $args\r\n";
    my $head = scalar <$sock>;
    my %seen = ();
    my $valid = 1;
    for (my $i = 0; $i < $ecount; $i++) {
        my $line = scalar <$sock>;
        $line =~ s/\r\n$//;
        $valid = 0 if (!exists $elems{$line} or exists $seen{$line});
        $seen{$line} = 1;
    }
    my $last = scalar <$sock>;
    Test::More::is("$head$valid $last", "VALUE 11 $ecount\r\n1 $tail\r\n",
                   "zop randget $args");
    if ($tail ne "END") {
        delete $elems{$_} for (keys %seen);
    }
}

# Initialize
$cmd = "get kvkey"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "get zkey1"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "get zkey2"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "get zkey3"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 1 0x01 2 create 11 0 0"; $val = "m1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 2 2"; $val = "m2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 3 2"; $val = "m3"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 4 2"; $val = "m4"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 2"; $val = "m5"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 3 2 create 11 0 0"; $val = "m3"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop create zkey3 11 0 0"; $rst = "CREATED";
mem_cmd_is($sock, $cmd, "", $rst);

# Success Cases
$cmd = "zop randget zkey1 0";
$rst = "VALUE 11 5
1 0x01 2 m1
2 2 m2
3 2 m3
4 2 m4
5 2 m5
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey1 10";
$rst = "VALUE 11 5
1 0x01 2 m1
2 2 m2
3 2 m3
4 2 m4
5 2 m5
END";
mem_cmd_is($sock, $cmd, "", $rst);
zop_randget_is("zkey1 2", 2, "END");
zop_randget_is("zkey1 1 delete", 1, "DELETED");
$cmd = "getattr zkey1 count"; $rst = "ATTR count=4\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
zop_randget_is("zkey1 2 drop", 2, "DELETED");
$cmd = "getattr zkey1 count"; $rst = "ATTR count=2\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
zop_randget_is("zkey1 1000", 2, "END");
$cmd = "zop randget zkey2 0 drop";
$rst = "VALUE 11 1
3 2 m3
DELETED_DROPPED";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop randget zkey2 1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop randget kvkey 1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey3 1"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey1 1001"; $rst = "CLIENT_ERROR invalid: too many count";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey1 -1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey1 1 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop randget zkey1 1 delete xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey3"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
