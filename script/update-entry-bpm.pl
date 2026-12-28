#!perl
use strict;
use 5.020;

#use Filter::signatures;
use feature 'signatures';
no warnings 'experimental::signatures';
use PerlX::Maybe;

use Filesys::DB;
use Filesys::DB::Entry;
use Filesys::DB::Watcher;
use Filesys::DB::Operation;

use Carp 'croak';
use Getopt::Long;
use POSIX 'strftime';
use Encode 'encode', 'decode';

use YAML 'LoadFile';

use File::Basename;

use Filesys::DB::FTS::Tokenizer; # just to load it for our triggers

GetOptions(
    'mountpoint|m=s' => \my $mountpoint,
    'alias|a=s'      => \my $mount_alias,
    'config|c=s'     => \my $config_file,
    'dsn|d=s'        => \my $dsn,
    'dry-run|n'      => \my $dry_run,
    'limit=i'        => \my $limit,
);

$dsn //= 'dbi:SQLite:dbname=db/filesys-db.sqlite';

my $store = Filesys::DB->new(
   dbh => {
        dsn => $dsn,
   }
);
$store->init_config(
    default_config_file => 'filesys-db.yaml',
    config_file         => $config_file,
);

if( $mount_alias and $mountpoint ) {
    $store->mountpoints->{ $mount_alias } = +{ directory => $mountpoint, alias => $mount_alias };
}

my $sql_where = <<SQL;
         mime_type = 'audio/mpeg'
     and bpm is null
order by entry_id desc
SQL
if( $limit ) {
    $sql_where .= " limit $limit";
}

my @columns = ('entry_id', 'entry_json');
my $sth = $store->entries( \@columns, $sql_where);

my @entries = map {
            Filesys::DB::Entry->from_row( $store, $_ )
    } $sth->fetchall_arrayref({})->@*;

for my $file ( @entries ) {
    say $file->{filename}->native;
    #open my $dr, '-|', 'deeprhythm-bpm', '-q', $file->{filename}->native
    #    or die "Couldn't launch deeprhythm-bpm: $!";
    #my $bpm = <$dr>;
    my $bpm = '0.0';
    $bpm =~ s!\s+\z!!;
    if( $bpm =~ /^([\d.]+)$/ ) {
        if( ! $dry_run ) {
            $file->update( $store, bpm => $bpm );
        }
    } else {
        say "Malformed BPM: '$bpm', skipping";
    }
    wait; # so we don't run out of PIDs
}
