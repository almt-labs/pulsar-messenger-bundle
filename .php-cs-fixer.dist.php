<?php

return (new PhpCsFixer\Config())
    ->setRules([
        '@Symfony' => true,
        // Keeps multi-line throws as written, so lines can stay within the 120-character limit.
        'single_line_throw' => false,
        // Keeps a multi-line "implements" list wrapped (one interface per line) instead of joining it.
        'class_definition' => ['single_line' => false, 'multi_line_extends_each_single_line' => true],
    ])
    ->setFinder(
        (new PhpCsFixer\Finder())
            ->in([
                __DIR__.'/bin',
                __DIR__.'/config',
                __DIR__.'/src',
                __DIR__.'/tests',
            ])
    )
;
