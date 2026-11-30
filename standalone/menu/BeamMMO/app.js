// BeamMMO standalone in-game menu app.
var app = angular.module('beamng.apps');

app.directive('beammoMenu', [function () {
  return {
    templateUrl: '/ui/modules/apps/BeamMMO/app.html',
    replace: true,
    restrict: 'EA',
    scope: true,
    controller: 'BeamMMOController'
  };
}]);

app.controller('BeamMMOController', ['$scope', function ($scope) {
  $scope.status = 'Local session ready';
  $scope.openDashboard = function () {
    window.open('http://127.0.0.1:8430/', '_blank');
  };
}]);
