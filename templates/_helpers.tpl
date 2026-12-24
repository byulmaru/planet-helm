{{- define "planet.env" -}}
envFrom:
  - secretRef:
      name: env
env:
  - name: ES_PASS
    valueFrom:
      secretKeyRef:
        name: elasticsearch-es-elastic-user
        key: elastic
  {{- if .Values.migration.postgres }}
  - name: DB_HOST
    value: postgres-switch
  - name: REPLICA_DB_HOST
    value: postgres-switch
  {{- end }}
{{- end }}

{{- define "planet.spread" -}}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        {{- toYaml . | nindent 8 }}
{{- end }}
