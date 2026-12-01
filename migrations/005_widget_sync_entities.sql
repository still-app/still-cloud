ALTER TABLE sync_changes DROP CONSTRAINT IF EXISTS sync_changes_entity_type_check;
ALTER TABLE sync_changes ADD CONSTRAINT sync_changes_entity_type_check CHECK (
    entity_type IN (
        'favorite',
        'history',
        'rotation_rule',
        'source',
        'preference',
        'metadata_override',
        'taste_profile',
        'widget_instance',
        'widget_plugin'
    )
);
