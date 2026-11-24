package LINBIT::PluginHelper;

use strict;
use warnings;
use Exporter 'import';
our @EXPORT_OK = qw(valid_legacy_name valid_uuid_name valid_snap_name valid_cloudinit_name valid_state_name valid_pvc_name valid_fleece_name valid_name get_images);

# use Data::Dumper;

sub valid_legacy_name {
    $_[0] =~ /^vm-\d+-disk-\d+\z/
}

sub valid_uuid_name {
    $_[0] =~ /^pm-[\da-f]{8}_\d+\z/
}

sub valid_snap_name {
    $_[0] =~ /^snap_.+_.+\z/
}

sub valid_cloudinit_name {
    $_[0] =~ /^vm-\d+-cloudinit\z/
}

sub valid_state_name {
    $_[0] =~ /^vm-\d+-state-.+\z/
}

sub valid_pvc_name {
    $_[0] =~ /^vm-\d+-pvc-.+\z/
}

sub valid_fleece_name {
    $_[0] =~ /^vm-\d+-fleece-.+\z/
}

sub valid_name {
         valid_legacy_name $_[0]
      or valid_uuid_name $_[0]
      or valid_cloudinit_name $_[0]
      or valid_state_name $_[0]
      or valid_pvc_name $_[0]
      or valid_fleece_name $_[0];
}

sub get_images {
    my ( $storeid, $vmid, $vollist, $resources, $node_name, $rg,
        $resource_definitions )
      = @_;

    my $res = [];
    foreach my $linstor_name ( keys %$resource_definitions ) {

        # skip if not from this RG
        next unless $rg eq $resource_definitions->{$linstor_name}->{rg_name};

        # skip if resource doesn't exist anywhere
        next unless exists $resources->{$linstor_name};

        my $owner;
        my $proxmox_name;
        if ($linstor_name =~ /^pm-[\da-f]{8}\z/) {
            $owner = $resource_definitions->{$linstor_name}->{vmid};
            # no 'Aux/pm/vmid' property (e.g., leftover of a failed alloc)
            next unless defined $owner;
            $proxmox_name = $linstor_name . "_" . $owner;
            next unless valid_uuid_name($proxmox_name);
        }
        elsif ($linstor_name =~ /^vm-(\d+)-/) {
            $owner = $1;    # aka "vmid"
            $proxmox_name = $linstor_name;
        } else {
            next;
        }

        my $volid = "$storeid:$proxmox_name";

        # filter, if we have been passed vmid or vollist
        next if defined $vmid and $vmid ne $owner;
        next
          if defined $vollist
          and 0 == ( scalar grep { $_ eq $volid } @$vollist );

        # Get node info: prefer current node, otherwise use first available node
        my $node_info;
        if (exists $resources->{$linstor_name}->{node_info}->{$node_name}) {
            $node_info = $resources->{$linstor_name}->{node_info}->{$node_name};
        } else {
            my @available_nodes = keys %{$resources->{$linstor_name}->{node_info}};
            next unless @available_nodes;
            $node_info = $resources->{$linstor_name}->{node_info}->{$available_nodes[0]};
        }

        # expect exactly one volume
        next unless $node_info->{nr_vols} == 1;

        my $size_kib = $node_info->{usable_size_kib};

        push @$res,
          {
            format => 'raw',
            volid  => $volid,
            size   => $size_kib * 1024,
            vmid   => $owner,
          };
    }

    return $res;
}

1;
