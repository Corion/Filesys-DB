#!perl
use strict;
use 5.020;

#use Filter::signatures;
use feature 'signatures';
no warnings 'experimental::signatures';
use PerlX::Maybe;

use Filesys::DB;
use Filesys::DB::Watcher;
use Filesys::DB::Operation;

use Carp 'croak';
use Getopt::Long;
use POSIX 'strftime';
use Encode 'encode', 'decode';

use JSON::Path;
use YAML 'LoadFile';

use File::Basename;

use Filesys::DB::FTS::Tokenizer; # so that the tokenizer subroutine is found

BEGIN {
$ENV{HOME} //= $ENV{USERPROFILE}; # to shut up Music::Tag complaining about undefined $ENV{HOME}
}

GetOptions(
    'mountpoint|m=s' => \my $mountpoint,
    'alias|a=s'      => \my $mount_alias,
    'config|c=s'     => \my $config_file,
    'dsn|d=s'        => \my $dsn,
    'dry-run|n'      => \my $dry_run,
    'attribute=s'    => \my $attribute_path,
    'value=s'        => \my $new_value,
    'rescan'         => \my $rescan,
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

my $ops = Filesys::DB::Operation->new(
    store => $store,
);

my $jpath = JSON::Path->new( $attribute_path );
for my $file ( @ARGV ) {
    my $entry;
    if( $file =~ m!/! ) {
        $entry = $store->find_direntry_by_filename( $file );
    } elsif( $file =~ /^\d+$/ ) {
        $entry = $store->find_direntry( $file );
    }
    say $entry->{filename}->native;

    if( $rescan ) {
        # re-scan the file, and set the new values to be updated by the
        # next part too:
        $ops->update_properties( $entry, dry_dun => $dry_run );
    }

    if( $new_value ) {

        # verbose: show/save old value
        my @values = grep { defined } $jpath->values($entry);
        say "$attribute_path=$_"
            for @values;
        $jpath->set( $entry, $new_value );
        say "---";
        my @values = $jpath->values($entry);
        say "$attribute_path=$_"
            for @values;

        if( ! $dry_run ) {
            # Ugh - if something updated another column in the meantime, that info
            # got lost. We should have a nicer by-column update function
            # but that is in conflict with using the JSON path...
            $store->insert_or_update_direntry( $entry );
        }
    };
}
