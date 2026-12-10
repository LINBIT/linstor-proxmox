package PVE::Storage::Custom::LINSTORPlugin;

use strict;
use warnings;
use Carp qw( confess );
use JSON::XS qw( decode_json encode_json );
use REST::Client;
use Storable qw(lock_store lock_retrieve);
use UUID;

use LINBIT::Linstor;
use LINBIT::PluginHelper
  qw(valid_legacy_name valid_uuid_name valid_cloudinit_name valid_state_name valid_snap_name valid_pvc_name valid_fleece_name valid_name get_images);

use PVE::Tools qw(trim);
use PVE::INotify;
use PVE::Storage;
use PVE::Storage::Plugin;

use base qw(PVE::Storage::Plugin);

my $PLUGIN_VERSION = '8.4.0';

# Configuration

my $default_controller = "localhost";
my $default_resourcegroup = "drbdgrp";
my $default_prefer_local_storage = "yes";
my $default_exact_size = "no";
my $default_allow_two_primaries = "yes";
my $default_status_cache = 60;
my $default_apicrt = undef;
my $default_apikey = undef;
my $default_apica = undef;
my $default_clusterlocktimeout = 0;
my $default_searchdomain = undef;

sub api {
   # PVE 5:   APIVER  2
   # PVE 6:   APIVER  3
   # PVE 6:   APIVER  4 e6f4eed43581de9b9706cc2263c9631ea2abfc1a / volume_has_feature
   # PVE 6:   APIVER  5 a97d3ee49f21a61d3df10d196140c95dde45ec27 / allow rename
   # PVE 6:   APIVER  6 8f26b3910d7e5149bfa495c3df9c44242af989d5 / prune_backups (fine, we don't support that content type)
   # PVE 6:   APIVER  7 2c036838ed1747dabee1d2c79621c7d398d24c50 / volume_snapshot_needs_fsfreeze (guess we are fine, upstream only implemented it for RDBPlugin; we are not that different to let's say LVM in this regard)
   # PVE 6:   APIVER  8 343ca2570c3972f0fa1086b020bc9ab731f27b11 / prune_backups (fine again, see APIVER 6)
   # PVE 7:   APIVER  9 3cc29a0487b5c11592bf8b16e96134b5cb613237 / resets APIAGE! changes volume_import/volume_import_formats
   # PVE 7.1: APIVER 10 a799f7529b9c4430fee13e5b939fe3723b650766 / rm/add volume_snapshot_{list,info} (not used); blockers to volume_rollback_is_possible (not used)
   # PVE 8.4: APIVER 11 e2dc01ac9f06fe37cf434bad9157a50ecc4a99ce / new_backup_provider/sensitive_properties; backup provider might be interesting, we can look at it later
   # PVE 9:   APIVER 12 280bb6be777abdccd89b1b1d7bdd4feaba9af4c2 / qemu_blockdev_options/rename_snapshot/get_formats
   # PVE 9:   APIVER 13 8818ff0d1d708512811e903f0d4463285e7ef975 / Introduce $hints parameter to activate_volume() and map_volume(); unused, but add parameter
   # PVE 9:   APIVER 13 0b1331ccda6d1604147a8161137091af949c580c / introduce on_update_hook_full() method; we don't use it
   # PVE 9:   APIVER 14 f6c3d28b015bfe1038d93b96ab3edcefdc0a70b0 / Introduce `get_identity()` plugin method
   # PVE 9:   APIVER 15 d88e33b49a1b61045dad74882d2eb85609ee607b / Add new `$snapname` parameter to the `volume_resize()` plugin method (unused, we can die on that); other unused snapshot changes we don't use
   # PVE 9:   APIVER 16 3d50f58bc813546c5fa06e9634d80abd0584e01d / Add `volname_for_format()` and friends; only called from the base alloc_image()/rename_volume(), which we don't call
   # PVE 9:   APIVER 17 3c65a2f9f84f2b3caa75ccadf5dc312374a82809 / Add volume types `vm-vol`, `vm-state` and `ct-vol`; unused, our parse_volname() keeps returning 'images', which is still accepted
   # PVE 9:   APIVER 17 41b27f4c5ae4561a83cdc0d991d9c71e1b508a9c / Allow `vm-vol`, `vm-state` and `ct-vol` as content types; unused, we keep 'images' and 'rootdir'
   # PVE 9:   APIVER 17 d0fda5307ebee8cc411885088ad219eec3fd9c71 / plugin metadata for the generated web UI dialog (title, advanced-properties, hidden-properties, display-name); used, see plugindata()/properties()
   #
   # we support all (not all features), we just have to be careful what we return
   # as for example PVE5 would not like a APIVER 3

   my $tested_apiver = 17;

   my $apiver = PVE::Storage::APIVER;
   my $apiage = PVE::Storage::APIAGE;

   # the plugin supports multiple PVE generations, currently we did not break anything, tell them what they want to hear if possible
   if ($apiver >= 2 and $apiver <= $tested_apiver) {
      return $apiver;
   }

   # if we are still in the APIAGE, we can still report what we have
   if ($apiver - $apiage < $tested_apiver) {
      return $tested_apiver;
   }

   # fallback that worked a very very long time ago, nowadays useless, as the core does APIVER - APIAGE checking
   return 3;
}

# we have to name it drbd, there is a hardcoded 'drbd' in Plugin.pm
sub type {
    return 'drbd';
}

sub plugindata {
    return {
        content => [ { images => 1, rootdir => 1 }, { images => 1 } ],
        # the following keys are used by the web UI integration for custom
        # storage plugins (APIVER 17); older PVE versions ignore them
        meta => {
            'display-name' => 'LINSTOR',
        },
        'advanced-properties' => {
            allowtwoprimaries  => 1,
            apicrt             => 1,
            apikey             => 1,
            apica              => 1,
            authtoken          => 1,
            statuscache        => 1,
            clusterlocktimeout => 1,
            searchdomain       => 1,
        },
        'hidden-properties' => {
            exactsize   => 1,
            preferlocal => 1,
        },
        # APIVER 11: these are not written to storage.cfg, they are passed
        # to on_add_hook()/on_update_hook(), we store them on our own (see
        # update_secrets()). The web UI renders them as password fields.
        'sensitive-properties' => {
            authtoken => 1,
        },
    };
}

sub properties {
    return {
        controller => {
            title       => "Controller(s)",
            description => "The IP of the LINSTOR controller (',' separated list allowed)",
            type        => 'string',
            default     => $default_controller,
        },
        resourcegroup => {
             title       => "Resource Group",
             description => "The name of a LINSTOR resource group which defines the deployment of new VMs.",
             type        => 'string',
             default     => $default_resourcegroup,
        },
        preferlocal => {
             title       => "Prefer Local Storage",
             description => "Prefer to create local storage",
             type        => 'string',
             enum        => [ 'yes', 'no' ],
             default     => $default_prefer_local_storage,
        },
        exactsize => {
             title       => "Exact Size",
             description => "Set size in DRBD res files. This allows online moving from another storage (e.g., LVM), but should only be set temporarily",
             type        => 'string',
             enum        => [ 'yes', 'no' ],
             default     => $default_exact_size,
        },
        allowtwoprimaries => {
             title       => "Allow Two Primaries",
             description => "Set allow-two-primaries (if set to 'no' this allows for DRBD protocols other than C, but disables live migration)",
             type        => 'string',
             enum        => [ 'yes', 'no' ],
             default     => $default_allow_two_primaries,
        },
        statuscache => {
             title       => "Status Cache (s)",
             description => "Time in seconds status information is cached, 0 means no extra cache",
             type        => 'integer',
             minimum     => 0,
             maximum     => 2*60*60,
             default     => $default_status_cache,
        },
        apicrt => {
             title       => "API Client Certificate",
             description => "Path to the client certificate.",
             type        => 'string',
             default     => $default_apicrt,
        },
        apikey => {
             title       => "API Client Key",
             description => "Path to the client private key",
             type        => 'string',
             default     => $default_apikey,
        },
        apica => {
             title       => "API CA Certificate",
             description => "Path to the CA certificate",
             type        => 'string',
             default     => $default_apica,
        },
        authtoken => {
             title       => "API Token",
             description => "LINSTOR API token (created with 'linstor controller auth create'). Enables https and is sent as bearer token. Has preference over a token in /var/lib/linstor.d/auth.json."
               . " Can not be unset in the web UI, use 'pvesm set <storage> --delete authtoken'.",
             type        => 'string',
        },
        clusterlocktimeout => {
             title       => "Cluster Lock Timeout (s)",
             description => "Timeout in seconds for the cluster storage lock. 0 means PVE default timeouts.",
             type        => 'integer',
             minimum     => 0,
             default     => $default_clusterlocktimeout,
        },
        searchdomain => {
             title       => "Search Domain",
             description => "Domain suffix appended to the Proxmox hostname (uname -n). Use when LINSTOR nodes are registered with FQDNs.",
             type        => 'string',
             default     => $default_searchdomain,
        },

    };
}

sub options {
    return {
        controller         => { optional => 1 },
        resourcegroup      => { optional => 0 },
        preferlocal        => { optional => 1 },
        exactsize          => { optional => 1 },
        allowtwoprimaries  => { optional => 1 },
        statuscache        => { optional => 1 },
        content            => { optional => 1 },
        disable            => { optional => 1 },
        nodes              => { optional => 1 },
        apicrt             => { optional => 1 },
        apikey             => { optional => 1 },
        apica              => { optional => 1 },
        authtoken          => { optional => 1 },
        clusterlocktimeout => { optional => 1 },
        searchdomain       => { optional => 1 },
    };
}

# helpers

sub cache_needs_update {
    my ($cache_file, $max_cache_age) = @_;
    my $mtime = (stat($cache_file))[9] || 0;

    return time - $mtime >= $max_cache_age
}

sub get_status_cache {
    my ($scfg) = @_;

    return $scfg->{statuscache} || $default_status_cache;
}

sub get_resource_group {
    my ($scfg) = @_;

    return $scfg->{resourcegroup} || $default_resourcegroup;
}

sub get_controllers {
    my ($scfg) = @_;

    return $scfg->{controller} || $default_controller;
}

sub get_node_name {
    my ($scfg) = @_;
    my $sd = $scfg->{searchdomain};
    my $nodename = PVE::INotify::nodename();

    $nodename .= ".$sd" if $sd;
    return $nodename;
}

sub get_preferred_local_node {
    my ($scfg) = @_;

    my $pref = $scfg->{preferlocal} || $default_prefer_local_storage;

    if ( lc $pref eq 'yes' ) {
        return get_node_name($scfg);
    }

    return undef;
}

sub get_exact_size {
    my ($scfg) = @_;

    my $pref = $scfg->{exactsize} || $default_exact_size;

    return lc $pref eq 'yes';
}

sub get_allow_two_primaries {
    my ($scfg) = @_;

    my $pref = $scfg->{allowtwoprimaries} || $default_allow_two_primaries;

    return lc $pref eq 'yes';
}

sub get_apicrt {
  my ($cfg) = @_;

  return $cfg->{apicrt} || $default_apicrt;
}

sub get_apikey {
  my ($cfg) = @_;

  return $cfg->{apikey} || $default_apikey;
}

sub get_apica {
  my ($cfg) = @_;

  return $cfg->{apica} || $default_apica;
}

# PVE does not store sensitive properties (see plugindata()) in storage.cfg,
# they are passed to on_add_hook()/on_update_hook() and we have to store them
# on our own. Like the in-tree plugins we keep them in the (root only, cluster
# wide) pmxcfs. We use one JSON file per storage, the keys are the names of
# the properties (e.g., {"authtoken":"..."}).
sub secrets_file_name {
    my ($storeid) = @_;

    return "/etc/pve/priv/storage/${storeid}.linstor.json";
}

sub read_secrets {
    my ($storeid) = @_;

    my $file = secrets_file_name($storeid);
    return {} if !-e $file;

    my $secrets = eval { decode_json( PVE::Tools::file_get_contents($file) ) };
    die "could not read secrets from '$file': $@" if $@;
    die "'$file' does not contain a JSON object\n" if ref($secrets) ne 'HASH';

    return $secrets;
}

sub delete_secrets {
    my ($storeid) = @_;

    my $file = secrets_file_name($storeid);
    unlink $file or $!{ENOENT} or die "removing '$file' failed: $!\n";
}

sub write_secrets {
    my ( $storeid, $secrets ) = @_;

    # do not keep empty files around
    return delete_secrets($storeid) if !%$secrets;

    my $file = secrets_file_name($storeid);
    mkdir "/etc/pve/priv/storage";
    PVE::Tools::file_set_contents( $file, encode_json($secrets) . "\n", 0600, 1 );
}

# %param: the sensitive properties as passed to on_{add,update}_hook(). A
# property that is not part of %param is kept, one that is undef is deleted.
sub update_secrets {
    my ( $class, $storeid, $secrets, %param ) = @_;

    my $sensitive = $class->plugindata()->{'sensitive-properties'} // {};
    foreach my $key ( keys %$sensitive ) {
        next if !exists $param{$key};

        if ( defined $param{$key} ) {
            $secrets->{$key} = $param{$key};
        } else {
            delete $secrets->{$key};
        }
    }

    write_secrets( $storeid, $secrets );
}

sub get_authtoken {
    my ( $scfg, $storeid ) = @_;

    # PVE < 8.4 (APIVER < 11) does not know about plugin defined sensitive
    # properties, there the token ends up in storage.cfg like any other option
    return $scfg->{authtoken} if $scfg->{authtoken};

    return undef if !defined $storeid;

    return read_secrets($storeid)->{authtoken};
}

sub linstor {
    my ( $scfg, $storeid ) = @_;

    my @controllers = split( /,/, get_controllers($scfg) );

    my $apicrt = get_apicrt($scfg);
    my $apikey = get_apikey($scfg);
    my $apica = get_apica($scfg);

    my $proto = "http";
    my $port = "3370";
    my $auth_json = '/var/lib/linstor.d/auth.json';

    # We enable https for the following reasons:
    # - client authentication: apicrt and apikey are set
    # - or an explicit CA is set (apica).
    # - or token authentication should be used (authtoken is set or auth.json exists)

    # the authtoken option has preference over auth.json
    my $token = get_authtoken( $scfg, $storeid );
    my $token_src = "the 'authtoken' option";
    if ( !defined $token and -e $auth_json ) {
        $token_src = "'$auth_json'";
        open my $fh, '<', $auth_json or die "cannot open $auth_json: $!\n";
        my $json = do { local $/; <$fh> };
        close $fh;
        my $data = decode_json($json);
        $token = $data->{token} or die "no 'token' key in $auth_json\n";
    }

    if ( (defined $apicrt and defined $apikey) or defined $apica or defined $token ) {
      $proto = "https";
      $port = "3371";
    }

    foreach my $controller (@controllers) {
        $controller = trim($controller);
        my $cli = REST::Client->new( {
          host => "${proto}://${controller}:${port}",
          cert => $apicrt,
          key => $apikey,
          ca => $apica,
        } );

        $cli->addHeader('User-Agent', 'linstor-proxmox/' . $PLUGIN_VERSION);
        if ( defined $token ) {
            $cli->addHeader('Authorization', "Bearer $token");
            # LINSTOR uses self signed certificates, so:
            $cli->getUseragent()->ssl_opts(verify_hostname => 0, SSL_verify_mode => 0);
        }
        return LINBIT::Linstor->new( { cli => $cli } )
          if $cli->GET('/health')->responseCode() eq '200';
    }

    # still here, check if we have a (stale) token and a controller with http only
    # make sure to not leak any tokens
    if ( defined $token ) {
        foreach my $controller (@controllers) {
            $controller = trim($controller);
            # construct new client, don't set any tokens
            my $cli = REST::Client->new( { host => "http://${controller}:3370" } );
            $cli->addHeader( 'User-Agent', 'linstor-proxmox/' . $PLUGIN_VERSION );
            die "A token is set via $token_src, no controller was reachable via https, but via http."
              . " This is not supported, we don't leak tokens! Enable https or remove stale tokens/token files on all hosts."
              if $cli->GET('/health')->responseCode() eq '200';
        }
    }

    die("could not connect to any LINSTOR controller");
}

sub volname_and_snap_to_snapname {
    my ( $volname, $snap ) = @_;
    return "snap_${volname}_${snap}";
}


sub uuid_strip_vmid {
    my ($volname) = @_;

    die "Not a valid uuid volume name ('$volname')"
      if !valid_uuid_name($volname);

    return substr( $volname, 0, 3 + 8 );
}

sub pm_name_to_linstor_name {
    my ($volname) = @_;

    # here we expect contexts that only have lecacy/uuid names, but not snapshot context
    die "Not a valid volume name ('$volname')" if !valid_name($volname);

    if ( valid_uuid_name($volname) ) {
        return uuid_strip_vmid($volname);
    }
    elsif (valid_legacy_name($volname)
        or valid_cloudinit_name($volname)
        or valid_state_name($volname)
        or valid_pvc_name($volname)
        or valid_fleece_name($volname) )
    {
        return $volname;
    }
    else {
        die "pm_name_to_linstor_name: '$volname' not valid";
    }
}

sub get_drbd_path {
    my ($linstor_name) = @_;
    return "/dev/drbd/by-res/$linstor_name/0";
}

sub local_drbd_path_exists {
    my ($linstor_name) = @_;

    my $drbd_path = get_drbd_path($linstor_name);
    return -e $drbd_path ? $drbd_path : undef;
}

sub get_dev_path {
    my ( $volname, $scfg, $storeid ) = @_;

    # we have to be a bit careful here, this one is called from contexts where the volname can be a snapname
    die "Not a valid volume name ('$volname')"
      if !valid_name($volname)
      and !valid_snap_name($volname);

    # snapshots and legacy names already have their final name
    my $linstor_name = $volname;
    $linstor_name = uuid_strip_vmid($volname) if valid_uuid_name($volname);

    # Try DRBD path first for backward compatibility
    my $drbd_path = get_drbd_path($linstor_name);
    return $drbd_path if local_drbd_path_exists($linstor_name);

    # For NVMe resources, activate and query API for device path
    if (defined($scfg)) {
        my $lsc = linstor( $scfg, $storeid );
        my $nodename = get_node_name($scfg);

        unless ($lsc->resource_exists($linstor_name, $nodename)) {
            eval { $lsc->activate_resource($linstor_name, $nodename); };
            die "Could not activate resource $linstor_name on $nodename: $@" if $@;
        }

        my $device_path = $lsc->get_nvme_device_path($linstor_name, $nodename);
        return $device_path if defined($device_path);
    }

    return $drbd_path;
}


# Storage implementation
#
# For APIVER 2
sub map_volume {
    my ( $class, $storeid, $scfg, $volname, $snap, $hints ) = @_;

    my $linstor_name = pm_name_to_linstor_name($volname);
    $volname = volname_and_snap_to_snapname( $linstor_name, $snap )
      if defined($snap);

    return get_dev_path( $volname, $scfg, $storeid );
}

# For APIVER 2
sub unmap_volume {
    return 1;
}

sub cluster_lock_storage {
    my ($class, $storeid, $shared, $timeout, $func, @param) = @_;

    my $cfg = PVE::Storage::config();
    my $scfg = $cfg->{ids}->{$storeid};
    my $user_timeout = $scfg->{clusterlocktimeout} || 0;

    # usually this gets called with undef. if so, we want to pass it along if the user did not set anything
    # if there is a timeout, then use the higher of the two values
    if (!defined($timeout)) {
        $timeout = $user_timeout if $user_timeout;
    } else {
        $timeout = $user_timeout if $user_timeout > $timeout;
    }

    return $class->SUPER::cluster_lock_storage($storeid, $shared, $timeout, $func, @param);
}

sub parse_volname {
    my ( $class, $volname ) = @_;

    if ( $volname =~ m/^(vm-(\d+)-[a-z][a-z0-9\-\_\.]*[a-z0-9]+)$/ ) {
        return ( 'images', $1, $2, undef, undef, undef, 'raw' );
    } elsif ( $volname =~ m/^(pm-[\da-f]{8}_(\d+))$/ ) {
        return ( 'images', $1, $2, undef, undef, undef, 'raw' );
    }

    die "unable to parse PVE volume name '$volname'\n";
}

# We need the storage ID to find the authtoken, so like the in-tree plugins
# that need it (e.g., RBD) we implement path() and not filesystem_path().
sub path {
    my ( $class, $scfg, $volname, $storeid, $snapname ) = @_;

    die "path: snapshot is not implemented ($snapname)\n" if defined($snapname);

    my ( $vtype, $name, $vmid ) = $class->parse_volname($volname);
    my $path = get_dev_path( $volname, $scfg, $storeid );

    return wantarray ? ( $path, $vmid, $vtype ) : $path;
}

# filesystem_path() does not get the storage ID and must never be called for
# this plugin. PVE itself only calls path(), filesystem_path() is only used by
# methods of the base class. All of those that are reachable for us have to be
# overridden (and use path()). If we end up here, an override is missing, the
# backtrace shows which one.
sub filesystem_path {
    confess "filesystem_path() is not supported by the LINSTOR plugin,"
      . " the calling method has to be overridden and has to use path()";
}

# The inherited one uses filesystem_path(). We do not use file_size_info() of
# the base class: its parameters changed within PVE 8 without an APIVER bump,
# and probing the image format of a raw device is pointless anyways. Like the
# in-tree LVM plugin we report the size of the block device.
#
# Do not switch to file_size_info() even after PVE 8 support is dropped. All
# PVE 9 versions have file_size_info($filename, $timeout, $file_format,
# $untrusted), so passing 'raw' as format would work there, but the function is
# explicitly not part of the plugin API and might change again without an
# APIVER bump. Calling blockdev has no such dependency.
sub volume_size_info {
    my ( $class, $scfg, $storeid, $volname, $timeout ) = @_;

    my $path = $class->path( $scfg, $volname, $storeid );

    my $size;
    PVE::Tools::run_command(
        [ '/sbin/blockdev', '--getsize64', $path ],
        timeout => $timeout,
        errmsg  => "can't get size of '$path'",
        outfunc => sub {
            my ($line) = @_;
            die "unexpected output from /sbin/blockdev: $line\n" if $line !~ /^(\d+)$/;
            $size = int($1);
        },
    );

    return wantarray ? ( $size, 'raw', 0, undef ) : $size;
}

sub create_base {
    my ( $class, $storeid, $scfg, $volname ) = @_;

    die "can't create base images in drbd storage\n";
}

sub clone_image {
    my ( $class, $scfg, $storeid, $volname, $vmid, $snap ) = @_;

    die "can't clone images in drbd storage\n";
}

sub alloc_image {
    my ( $class, $storeid, $scfg, $vmid, $fmt, $name, $size ) = @_;

    # a minimum size in general makes sense, if a disk is too small
    # drbd/drbd-utils simply refuse to work on these. the limit was
    # 5MB, but with that we saw weird side effects: on LVM for example
    # 5MB became 8MB (2 * 4MB). So far so good. when one backups a VM
    # with an EFI disk on DRBD everything looks fine, but on restore:
    # - PVE tries to create a 540672 bytes EFI disk
    # - the actual disk became larger (8MB in the example)
    # - vma has code that tolerates 4MB size differences, otherwise
    #   it bails out that sizes do not match.
    # - with 8MB we were over that tolerance => use a smaller cap
    #   (i.e. 3MB) to be in that tolerance

    my $min_kib = 3*1024;
    $size = $min_kib unless $size > $min_kib;

    die "unsupported format '$fmt'" if $fmt ne 'raw';

    my $linstor_name;
    my $proxmox_name;

    my $lsc       = linstor( $scfg, $storeid );
    my $resources = $lsc->get_resources();

    # pvesm defines that '' is used to flag that a name should be generated
    # so we don't use 'defined()', but a plain 'if':
    if ($name) {
        if ( valid_uuid_name($name) ) {
            $proxmox_name = $name;
            $linstor_name = uuid_strip_vmid($proxmox_name);
        }
        elsif (valid_legacy_name($name)
            or valid_state_name($name)
            or valid_pvc_name($name)
            or valid_fleece_name($name) ) {
            $proxmox_name = $name;
            $linstor_name = $proxmox_name;
        }
        elsif ( valid_cloudinit_name($name) ) {
            $proxmox_name = $name;
            $linstor_name = $proxmox_name;
            # we might have been called via a VM start on a diskless node that does not have the actual device yet
            # proxmox stats the device path, fails, and tries to recreate the cloud-init image
            # but the image actually already exists in LINSTOR, we might be done here,
            # we get an activate_volume() that creates the diskless assignment later.
            return $proxmox_name if exists $resources->{$linstor_name};
            # but if it does not exist yet (e.g., a cloud-init (re)create), we continue as usual
        }
        else {
            die
              "allocated name ('$name') has to be a valid UUID, legacy, state, or cloud-init name";
        }

        die "volume '$linstor_name' already exists\n"
          if exists $resources->{$linstor_name};
    }
    else {
        for ( my $i = 1 ; $i < 100 ; $i++ ) {
            my $tn = "pm-" . lc substr( UUID::uuid(), 0, 8 );
            if ( !exists( $resources->{$tn} ) ) {
                $linstor_name = $tn;
                $proxmox_name = "${tn}_${vmid}";
                last;
            }
        }
    }

    die "unable to allocate an image name for VM $vmid in storage '$storeid'\n"
      if !defined($proxmox_name) or !defined($linstor_name);

    eval {
        my $res_grp             = get_resource_group($scfg);
        my $local_node_name     = get_preferred_local_node($scfg);
        my $exact_size          = get_exact_size($scfg);
        my $allow_two_primaries = get_allow_two_primaries($scfg);

        # Validate NVMe resource groups have PlaceCount = 1
        $lsc->validate_resource_group_for_nvme($res_grp);

        if ( defined($local_node_name) ) {
            print "\nNOTICE\n"
              . "  Trying to create diskful resource ($linstor_name) on ($local_node_name).\n";
        }
        $lsc->create_resource( $linstor_name, $size, $res_grp, $local_node_name, $exact_size, $allow_two_primaries );
        $lsc->set_vmid( $linstor_name, $vmid ); # does not hurt, even for legacy names
    };
    confess $@ if $@;

    return $proxmox_name;
}

sub free_image {
    my ( $class, $storeid, $scfg, $volname, $isBase ) = @_;

    my $lsc = linstor( $scfg, $storeid );
    my $in_use = 1;

    my $linstor_name = pm_name_to_linstor_name($volname);

    foreach (0..9) {
      my $resources = $lsc->update_resources();
      $in_use = $resources->{$linstor_name}->{in_use};
      last if (! $in_use);
      sleep(1);
    }

    warn "Resource $linstor_name still in use after giving it some time" if ($in_use);

    # yolo, what else should we do...
    eval { $lsc->delete_resource($linstor_name); };
    confess $@ if $@;

    return undef;
}

sub list_images {
    my ( $class, $storeid, $scfg, $vmid, $vollist, $cache ) = @_;

    my $nodename = get_node_name($scfg);

    # unlike 'status' this is not called in loops like crazy, we can get a current view via update_...():
    $cache->{"linstor:resources"} = linstor( $scfg, $storeid )->update_resources()
      unless $cache->{"linstor:resources"};
    $cache->{"linstor:resource_definitions"} =
      linstor( $scfg, $storeid )->update_resource_definitions()
      unless $cache->{"linstor:resource_definitions"};

    # TODO:
    # Currently we have/expect one resource per volume per proxmox disk image,
    # we do not (yet) use or expect multi-volume resources, even thought it may
    # be useful to have all vm images in one "consistency group".
    # On the other hand this would make moving disks hard(er).

    my $resources            = $cache->{"linstor:resources"};
    my $resource_definitions = $cache->{"linstor:resource_definitions"};
    my $res_grp              = get_resource_group($scfg);

    return get_images( $storeid, $vmid, $vollist,
        $resources, $nodename, $res_grp, $resource_definitions );
}

sub status {
    my ( $class, $storeid, $scfg, $cache ) = @_;
    my $res_grp = get_resource_group($scfg);

    my $cache_key = 'linstor:sizeinfos';
    my $info_cache = '/var/cache/linstor-proxmox/sizeinfos';
    unless($cache->{$cache_key}) {
        my $max_age = get_status_cache($scfg);

        if ($max_age and not cache_needs_update($info_cache, $max_age)) {
            $cache->{$cache_key} = lock_retrieve($info_cache);
        } else {
            # plugin uses 0 for disabled cache, LINSTOR -1, but no actual difference, so...
            my $infos = linstor( $scfg, $storeid )->query_all_size_info($max_age);
            $cache->{$cache_key} = $infos;
            lock_store($infos, $info_cache) if $max_age;
        }
    }

    my $total = $cache->{$cache_key}->{$res_grp}->{space_info}->{capacity_in_kib};
    my $avail = $cache->{$cache_key}->{$res_grp}->{space_info}->{available_size_in_kib};
    return undef unless defined($total); # key/RG does not even exist, mark undef == "inactive"
    if ($total == 0) { # might have been called very early on system boot/LINSTOR startup, invalidate caches but continue
        my $infos = linstor( $scfg, $storeid )->query_all_size_info(-1);
        $cache->{$cache_key} = $infos;
        lock_store($infos, $info_cache);
    }

    # they want it in bytes
    $total *= 1024;
    $avail *= 1024;
    my $used = $total - $avail;
    $used = 0 if $used < 0; # there was a linstor bug in calculating thin storage, at least don't generate negative value
    return ( $total, $avail, $used, 1 );
}

sub on_add_hook {
    my ( $class, $storeid, $scfg, %param ) = @_;

    # new storage: start from scratch, do not inherit stale secrets
    $class->update_secrets( $storeid, {}, %param );

    return undef;
}

sub on_update_hook {
    my ( $class, $storeid, $scfg, %param ) = @_;

    $class->update_secrets( $storeid, read_secrets($storeid), %param );

    return undef;
}

sub on_delete_hook {
    my ( $class, $storeid, $scfg ) = @_;

    delete_secrets($storeid);

    return undef;
}

sub activate_storage {
    my ( $class, $storeid, $scfg, $cache ) = @_;

    return undef;
}

sub deactivate_storage {
    my ( $class, $storeid, $scfg, $cache ) = @_;

    return undef;
}

sub activate_volume {
    my ( $class, $storeid, $scfg, $volname, $snap, $cache, $hints ) = @_;

    my $linstor_name = pm_name_to_linstor_name($volname);

    my $lsc = eval { linstor( $scfg, $storeid ) };
    if ($@) {
        # controller unreachable, try to use existing local DRBD device
        die "snapshot activation requires a reachable LINSTOR controller\n" if $snap;
        if ( local_drbd_path_exists($linstor_name) ) {
            warn "LINSTOR controller unreachable, using existing local DRBD device for $linstor_name\n";
            return undef;
        }
        die "could not connect to any LINSTOR controller"
          . " and no local DRBD device exists for $linstor_name\n";
    }

    if ($snap) {    # need to create this resource from snapshot
        my $snapname = volname_and_snap_to_snapname( $linstor_name, $snap );
        my $new_volname = $snapname;
        if ( !$lsc->resource_exists($new_volname) ) {
            eval {
                $lsc->restore_snapshot( $linstor_name, $snapname, $new_volname );
            };
            confess $@ if $@;
        }
        $linstor_name = $new_volname; # for the rest of this function switch the name
    }

    # try to unset exact size if no longer present in scfg
    my $exact_size = get_exact_size($scfg);
    if ( !$exact_size ) {
        eval {
            $lsc->set_rd_prop( $linstor_name, 'DrbdOptions/ExactSize',
                LINBIT::Linstor::bool2linstor($exact_size) );
        };
    }

    eval { $lsc->activate_resource( $linstor_name, get_node_name($scfg) ); };
    confess $@ if $@;

    return undef;
}

sub deactivate_volume {
    my ( $class, $storeid, $scfg, $volname, $snapname, $cache ) = @_;

    die "deactivate_volume: snapshot not implemented ($snapname)\n" if $snapname;

    my $nodename     = get_node_name($scfg);
    my $linstor_name = pm_name_to_linstor_name($volname);

    my $lsc = eval { linstor( $scfg, $storeid ) };
    if ($@) {
        warn "LINSTOR controller unreachable, skipping deactivation for $linstor_name\n";
        return undef;
    }

# deactivate_resource only removes the assignment if diskless, so this could be a single call.
# We do all this unnecessary dance to print the NOTICE.
    my $was_diskless_client =
      $lsc->resource_exists_intentionally_diskless( $linstor_name, $nodename );

    if ($was_diskless_client) {
        print "\nNOTICE\n"
          . "  Intentionally removing diskless assignment ($linstor_name) on ($nodename).\n"
          . "  It will be re-created when the resource is actually used on this node.\n";

        eval { $lsc->deactivate_resource( $linstor_name, $nodename ); };
        confess $@ if $@;
    }

    return undef;
}

sub volume_resize {
    my ( $class, $scfg, $storeid, $volname, $size, $running, $snapname ) = @_;

    # APIVER 15
    # Plugins that do not support the `snapshot-as-volume-chain` configuration option may either die when `$snapname` is set or must implement resizing snapshots.
    die "volume_resize snapshot is not implemented ($snapname)\n" if defined($snapname);

    my $size_kib     = ( $size / 1024 );
    my $linstor_name = pm_name_to_linstor_name($volname);

    eval { linstor( $scfg, $storeid )->resize_resource( $linstor_name, $size_kib ); };
    confess $@ if $@;

    return 1;
}

sub volume_snapshot {
    my ( $class, $scfg, $storeid, $volname, $snap ) = @_;

    my $linstor_name = pm_name_to_linstor_name($volname);
    my $snapname     = volname_and_snap_to_snapname( $linstor_name, $snap );

    eval { linstor( $scfg, $storeid )->create_snapshot( $linstor_name, $snapname ); };
    confess $@ if $@;

    return 1;
}

sub volume_snapshot_rollback {
    my ( $class, $scfg, $storeid, $volname, $snap ) = @_;

    my $linstor_name = pm_name_to_linstor_name($volname);
    my $snapname     = volname_and_snap_to_snapname( $linstor_name, $snap );

    eval { linstor( $scfg, $storeid )->rollback_snapshot( $linstor_name, $snapname ); };
    confess $@ if $@;

    return 1;
}

sub volume_snapshot_delete {
    my ( $class, $scfg, $storeid, $volname, $snap ) = @_;

    my $linstor_name = pm_name_to_linstor_name($volname);
    my $snapname     = volname_and_snap_to_snapname( $linstor_name, $snap );

    my $lsc = linstor( $scfg, $storeid );

    # on backup we created a resource from the given snapshot
    # on cleanup we as plugin only get a volume_snapshot_delete
    # so we have to do some "heuristic" to also clean up the resource we created
    # backup would be: if ( $snap eq 'vzdump' )
    # but we also want to delete "tempoarary snapshot resources" when they got activated via a clone
    # this is a nop if the resource does not exist
    eval { $lsc->delete_resource( $snapname ); };
    confess $@ if $@;

    eval { $lsc->delete_snapshot( $linstor_name, $snapname ); };
    confess $@ if $@;

    return 1;
}

# Export/import via 'raw+size', used by PVE for everything that is not a live
# NBD mirror: offline storage migration, remote migration of stopped VMs and of
# containers (pct remote-migrate), 'pvesm export/import'.
#
# A LINSTOR volume is a plain DRBD block device, so this follows the in-tree
# LVM plugin: the stream is an 8 byte size header followed by the raw data.
# Snapshots and incremental streams are not supported.

sub volume_export_formats {
    my ( $class, $scfg, $storeid, $volname, $snapshot, $base_snapshot, $with_snapshots ) = @_;

    # exporting a snapshot would require instantiating a resource from it; not (yet) supported
    return () if defined($snapshot);

    return $class->volume_import_formats( $scfg, $storeid, $volname, $snapshot,
        $base_snapshot, $with_snapshots );
}

sub volume_export {
    my ( $class, $scfg, $storeid, $fh, $volname, $format, $snapshot, $base_snapshot,
        $with_snapshots ) = @_;

    die "volume export format $format not available for $class\n"
      if $format ne 'raw+size';
    die "cannot export volumes together with their snapshots in $class\n"
      if $with_snapshots;
    die "cannot export a snapshot in $class\n"           if defined($snapshot);
    die "cannot export an incremental stream in $class\n" if defined($base_snapshot);

    # make sure there is a local DRBD device (creates a diskless assignment if needed).
    # DRBD 9 allows read-only opens while Secondary, so no promotion is required.
    $class->activate_volume( $storeid, $scfg, $volname );

    my $path = $class->path( $scfg, $volname, $storeid );
    my $size = $class->volume_size_info( $scfg, $storeid, $volname );

    PVE::Storage::Plugin::write_common_header( $fh, $size );
    PVE::Tools::run_command(
        [ 'dd', "if=$path", 'bs=64k', 'status=progress' ],
        output  => '>&' . fileno($fh),
        errmsg  => "could not export '$volname'",
        errfunc => sub { print STDERR "$_[0]\n" },
    );

    return;
}

sub volume_import_formats {
    my ( $class, $scfg, $storeid, $volname, $snapshot, $base_snapshot, $with_snapshots ) = @_;

    return () if $with_snapshots;          # not supported
    return () if defined($base_snapshot);  # not supported

    return ('raw+size');
}

sub volume_import {
    my ( $class, $scfg, $storeid, $fh, $volname, $format, $snapshot, $base_snapshot,
        $with_snapshots, $allow_rename ) = @_;

    die "volume import format $format not available for $class\n"
      if $format ne 'raw+size';
    die "cannot import volumes together with their snapshots in $class\n"
      if $with_snapshots;
    die "cannot import an incremental stream in $class\n" if defined($base_snapshot);

    my ( undef, $name, $vmid, undef, undef, undef, $file_format ) =
      $class->parse_volname($volname);
    die "cannot import format $format into a volume of format $file_format\n"
      if $file_format ne 'raw';

    my $lsc = linstor( $scfg, $storeid );
    my $size_bytes;

    my $allocname = $class->cluster_lock_storage(
        $storeid,
        $scfg->{shared},
        undef,
        sub {
            # Prefer a fresh UUID name (the plugin's default naming scheme) whenever
            # the caller allows renaming; the source name is often a legacy name of
            # another storage type (e.g. 'vm-100-disk-0'). Only keep the requested
            # name if renaming is not allowed.
            my $alloc_name = $name;
            if ($allow_rename) {
                $alloc_name = undef;
            }
            elsif ( $lsc->resource_exists( pm_name_to_linstor_name($name) ) ) {
                die "volume $name already exists\n";
            }

            ($size_bytes) = PVE::Storage::Plugin::read_common_header($fh);
            my $size_kib = int( ( $size_bytes + 1023 ) / 1024 );

            return $class->alloc_image( $storeid, $scfg, $vmid, 'raw', $alloc_name, $size_kib );
        },
    );

    eval {
        $class->activate_volume( $storeid, $scfg, $allocname );
        my $path = $class->path( $scfg, $allocname, $storeid )
          or die "internal error: no path for newly allocated volume $allocname\n";

        # On thin backing storage fresh volumes read zeros, so zero blocks do not
        # need to be written (keeps thin pools thin on all replicas).
        my $linstor_name = pm_name_to_linstor_name($allocname);
        my $sparse = eval { $lsc->resource_reads_zeros($linstor_name) } ? 1 : 0;
        my @dd_opts = $sparse ? ('conv=sparse') : ();

        if ( PVE::Storage::Plugin->can('import_raw_stream') ) {
            PVE::Storage::Plugin::import_raw_stream( $fh, $path, $size_bytes, \@dd_opts );
        }
        else {    # older PVE: no size verification available
            PVE::Tools::run_command(
                [ 'dd', "of=$path", 'bs=64k', @dd_opts ],
                input   => '<&' . fileno($fh),
                errfunc => sub { print STDERR "$_[0]\n" },
            );
        }
    };
    if ( my $err = $@ ) {
        eval { $class->free_image( $storeid, $scfg, $allocname, 0 ); };
        warn $@ if $@;
        die $err;
    }

    return "$storeid:$allocname";
}

sub rename_volume {
    my ( $class, $scfg, $storeid, $source_volname, $target_vmid,
        $target_volname )
      = @_;

    die "rename_volume only possible for uuid disk names"
      if !valid_uuid_name($source_volname);

    die "rename_volume only possible if target name is unset"
      if defined($target_volname);

    # we keep the UUID name, we just switch to a new VM
    my $linstor_name = pm_name_to_linstor_name($source_volname);
    $target_volname = $linstor_name . "_" . $target_vmid;

    eval { linstor( $scfg, $storeid )->set_vmid( $linstor_name, $target_vmid ); };
    confess $@ if $@;

    return "${storeid}:${target_volname}";
}

sub volume_has_feature {
    my ( $class, $scfg, $feature, $storeid, $volname, $snapname, $running ) =
      @_;

    my $features = {
        copy     => { base    => 1, current => 1 },
        snapshot => { current => 1 },
    };

    # pretend we can rename stuff, but fail for legacy names.
    $features->{rename} = {current => 1};

    # sparseinit is hidden behind a check as we don't want to query the controller if not needed
    # this is called on the new volume, but just put a snapname guard, as pm_name_to_linstor_name does not handle it anyways
    if ( $feature eq 'sparseinit' and !$snapname ) {
        my $linstor_name = pm_name_to_linstor_name($volname);
        $features->{sparseinit} = { base => 1, current => 1 }
          if linstor( $scfg, $storeid )->resource_reads_zeros($linstor_name);
    }

    # TODO: NVMe resources don't support snapshots at the moment
    if ( $feature eq 'snapshot' ) {
        my $linstor_name = pm_name_to_linstor_name($volname);
        $features->{snapshot} = { current => 0 }
          if linstor( $scfg, $storeid )->resource_uses_nvme($linstor_name);
    }

    my ( $vtype, $name, $vmid, $basename, $basevmid, $isBase ) =
      $class->parse_volname($volname);

    my $key = undef;
    if ($snapname) {
        $key = 'snap';
    }
    else {
        $key = $isBase ? 'base' : 'current';
    }
    return 1 if $features->{$feature}->{$key};

    return undef;
}

1;
# vim: set et sw=4 :
