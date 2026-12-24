import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:provider/provider.dart';

import 'package:omi/backend/schema/folder.dart';
import 'package:omi/l10n/app_localizations.dart';
import 'package:omi/pages/conversations/widgets/create_folder_sheet.dart';
import 'package:omi/providers/folder_provider.dart';

final _folder = Folder(
  id: 'work',
  name: 'Work',
  description: 'Anything about cooking',
  color: '#6B7280',
  icon: 'folder',
  createdAt: DateTime.utc(2026),
  updatedAt: DateTime.utc(2026),
  order: 0,
  isDefault: false,
  isSystem: false,
  conversationCount: 1,
);

class _RecordingFolderProvider extends FolderProvider {
  final descriptions = <String?>[];

  @override
  Future<Folder?> updateFolder(
    String folderId, {
    String? name,
    String? description,
    String? color,
    String? icon,
  }) async {
    descriptions.add(description);
    return _folder;
  }
}

void main() {
  // A null description is left out of the request, so the server would keep the old one.
  for (final (typed, sent) in [('', ''), ('  ', ''), (' Client meetings ', 'Client meetings')]) {
    testWidgets('saving a folder with its description changed to "$typed" sends "$sent"', (tester) async {
      final folders = _RecordingFolderProvider();
      addTearDown(folders.dispose);
      await tester.pumpWidget(ChangeNotifierProvider<FolderProvider>.value(
        value: folders,
        child: MaterialApp(
          localizationsDelegates: AppLocalizations.localizationsDelegates,
          supportedLocales: const [Locale('en')],
          home: Scaffold(
            body: Builder(
              builder: (context) => TextButton(
                onPressed: () => showCreateFolderBottomSheet(context, folderToEdit: _folder),
                child: const Text('open'),
              ),
            ),
          ),
        ),
      ));
      await tester.tap(find.text('open'));
      await tester.pumpAndSettle();

      await tester.enterText(find.widgetWithText(TextField, 'Anything about cooking'), typed);
      await tester.pump();
      await tester.tap(find.text('Save'));
      await tester.pumpAndSettle();

      expect(folders.descriptions, [sent]);
      expect(find.byType(CreateFolderBottomSheet), findsNothing);
    });
  }
}
