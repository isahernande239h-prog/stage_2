package es.ulpgc.bigdata.searchengine.commons.text;

/** year es el ano de publicacion original (casi nunca viene); releaseYear el de Gutenberg. */
public record BookMetadata(String title, String author, String language, Integer year, Integer releaseYear) {}
